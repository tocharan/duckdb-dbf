#include "dbf_reader.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/bswap.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include <cstring>

namespace duckdb {

DbfReader::DbfReader(ClientContext &context, const std::string &file_path) : context(context), file_path(file_path) {
}

DbfReader::~DbfReader() {
}

void DbfReader::Open() {
	auto &fs = FileSystem::GetFileSystem(context);
	handle = fs.OpenFile(file_path, FileFlags::FILE_FLAGS_READ);
	ReadHeader();
}

void DbfReader::ReadHeader() {
	handle->Read(&header, 32);
	// Fields start at offset 32
	idx_t field_pos = 32;
	idx_t record_offset = 0;
	idx_t null_flag_bits = 0;
	const bool is_foxpro = header.m_iType >= 0x30 && header.m_iType <= 0x32;
	while (field_pos < header.m_uFirstRecordOffset - 1) {
		DbfRecord field_buf;
		handle->Read(&field_buf, 32);

		if (field_buf.m_archName[0] == 0x0D || field_buf.m_archName[0] == 0x1A) { // End of field descriptors
			break;
		}

		DbfField field;
		char name[12] = {0};
		std::memcpy(name, field_buf.m_archName, 11);
		field.name = std::string(name);
		field.type = static_cast<DbfType>(field_buf.chFieldType);
		field.length = field_buf.m_uLength;
		field.decimal_count = field_buf.m_uDecimalPlaces;
		field.offset = record_offset;
		record_offset += field.length;

		// _NullFlags has one bit per nullable field, V and Q fields have an additional bit in front of it
		if (field.type == DbfType::VARCHAR || field.type == DbfType::VARBINARY) {
			null_flag_bits++;
		}
		if (is_foxpro && (field_buf.m_fFlags & 0x02)) {
			field.nullable = true;
			field.null_bit = null_flag_bits++;
		}
		if (field.type == DbfType::NULL_FLAGS) {
			null_flags_offset = field.offset;
			null_flags_length = field.length;
		}

		fields.push_back(field);
		field_pos += 32;
	}
	if (is_foxpro) {
		handle->Seek(263);
	}
}

void DbfReader::OpenMemoFile() {
	auto &fs = FileSystem::GetFileSystem(context);
	auto separator = file_path.find_last_of("/\\");
	auto dot = file_path.rfind('.');
	const bool has_extension = dot != std::string::npos && (separator == std::string::npos || dot > separator);
	const auto base = has_extension ? file_path.substr(0, dot) : file_path;

	for (auto extension : {".fpt", ".FPT", ".Fpt"}) {
		memo_handle =
		    fs.OpenFile(base + extension, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
		if (memo_handle) {
			break;
		}
	}
	if (!memo_handle) {
		throw IOException("Cannot read memo fields of \"%s\": memo file \"%s.fpt\" not found", file_path, base);
	}
	// All numbers in the memo file are big endian
	uint16_t block_size;
	memo_handle->Read(&block_size, sizeof(block_size), 6);
	memo_block_size = BSwapIfLE(block_size);
	if (memo_block_size == 0) {
		throw IOException("Cannot read memo fields of \"%s\": memo file has an invalid block size", file_path);
	}
}

Value DbfReader::ReadMemo(const DbfField &field, const_data_ptr_t data) {
	// The record only has the block number of the memo: binary in Visual FoxPro, text in older versions
	uint64_t block = 0;
	if (field.length == 4) {
		block = Load<uint32_t>(data);
	} else {
		for (idx_t i = 0; i < field.length; i++) {
			if (data[i] >= '0' && data[i] <= '9') {
				block = block * 10 + (data[i] - '0');
			}
		}
	}
	if (block == 0) {
		return Value(nullptr);
	}
	if (!memo_handle) {
		OpenMemoFile();
	}

	// Check the bounds first, a damaged pointer should not lead to a huge allocation
	const idx_t file_size = memo_handle->GetFileSize();
	const idx_t header_size = 8;
	if (block > file_size / memo_block_size || block * memo_block_size + header_size > file_size) {
		throw IOException("Invalid memo pointer in \"%s\", record %llu, field \"%s\"", file_path, current_record + 1,
		                  field.name);
	}
	const idx_t position = block * memo_block_size;
	uint32_t block_header[2];
	memo_handle->Read(block_header, header_size, position);
	const uint32_t type = BSwapIfLE(block_header[0]);
	const uint32_t length = BSwapIfLE(block_header[1]);
	if (type != 1 || length > file_size - position - header_size) {
		throw IOException("Invalid memo block in \"%s\", record %llu, field \"%s\"", file_path, current_record + 1,
		                  field.name);
	}
	if (length == 0) {
		return Value(nullptr);
	}
	std::string memo(length, '\0');
	memo_handle->Read(&memo[0], length, position + header_size);
	stripUnicode(memo);
	return Value(memo);
}

static Value ReadDatetime(const_data_ptr_t data) {
	static constexpr int64_t JULIAN_UNIX_EPOCH = 2440588;
	static constexpr int64_t MIN_JULIAN_DAY = 1721426; // 0001-01-01
	static constexpr int64_t MAX_JULIAN_DAY = 5373484; // 9999-12-31
	static constexpr int64_t SECONDS_PER_DAY = 86400;

	const int64_t julian_day = Load<int32_t>(data);
	const int64_t milliseconds = Load<int32_t>(data + 4);
	// An empty datetime is stored as day 0
	if (julian_day < MIN_JULIAN_DAY || julian_day > MAX_JULIAN_DAY || milliseconds < 0 ||
	    milliseconds >= SECONDS_PER_DAY * 1000) {
		return Value(nullptr);
	}
	// FoxPro datetimes have a precision of a second, but are frequently stored one millisecond short
	const int64_t seconds = (milliseconds + 500) / 1000;
	return Value::TIMESTAMP(Timestamp::FromEpochSeconds((julian_day - JULIAN_UNIX_EPOCH) * SECONDS_PER_DAY + seconds));
}

bool DbfReader::IsNull(const DbfField &field, const std::vector<uint8_t> &record_data) const {
	if (!field.nullable || field.null_bit / 8 >= null_flags_length) {
		return false;
	}
	const idx_t position = null_flags_offset + field.null_bit / 8;
	return position < record_data.size() && (record_data[position] >> (field.null_bit % 8)) & 1;
}

Value DbfReader::ReadValue(const DbfField &field, const std::vector<uint8_t> &record_data) {
	if (field.offset + field.length > record_data.size() || IsNull(field, record_data)) {
		return Value(nullptr);
	}
	auto data = record_data.data() + field.offset;

	// Binary fields
	switch (field.type) {
	case DbfType::INTEGER:
		return field.length == 4 ? Value::INTEGER(Load<int32_t>(data)) : Value(nullptr);
	case DbfType::DOUBLE:
	case DbfType::BINARY:
		return field.length == 8 ? Value::DOUBLE(Load<double>(data)) : Value(nullptr);
	case DbfType::DATETIME:
		return field.length == 8 ? ReadDatetime(data) : Value(nullptr);
	case DbfType::CURRENCY:
		return field.length == 8 ? Value::DECIMAL(hugeint_t(Load<int64_t>(data)), 19, 4) : Value(nullptr);
	case DbfType::MEMO:
		return ReadMemo(field, data);
	default:
		break;
	}

	// Text fields
	std::string raw_val(reinterpret_cast<const char *>(data), field.length);

	// Trim whitespace
	auto first = raw_val.find_first_not_of(' ');
	if (std::string::npos == first) {
		return Value(nullptr);
	}
	auto last = raw_val.find_last_not_of(' ');
	std::string val = raw_val.substr(first, (last - first + 1));

	switch (field.type) {
	case DbfType::CHARACTER:
		stripUnicode(val);
		return Value(val);
	case DbfType::NUMERIC:
	case DbfType::FLOAT:
		try {
			if (field.decimal_count > 0) {
				return Value::DOUBLE(std::stod(val));
			}
			return Value::BIGINT(std::stoll(val));
		} catch (...) {
			return Value(nullptr);
		}
	case DbfType::LOGICAL:
		if (val == "T") {
			return Value::BOOLEAN(true);
		}
		if (val == "F") {
			return Value::BOOLEAN(false);
		}
		return Value(nullptr);
	case DbfType::DATE:
		// DBF Date is YYYYMMDD
		if (val.length() != 8) {
			return Value(nullptr);
		}
		try {
			int year = std::stoi(val.substr(0, 4));
			int month = std::stoi(val.substr(4, 2));
			int day = std::stoi(val.substr(6, 2));
			return Value::DATE(year, month, day);
		} catch (...) {
			return Value(nullptr);
		}
	default:
		// to implement
		// TIMESTAMP (dBase 7), GENERAL, BLOB, VARCHAR, VARBINARY
		return Value(nullptr);
	}
}

bool DbfReader::ReadNextRecord(DataChunk &output, idx_t &output_idx, const vector<column_t> &column_ids) {
	std::vector<uint8_t> record_data(header.m_uRecordSize - 1);

	while (current_record < header.m_uNumRecords) {
		// Seek to record position
		handle->Seek(header.m_uFirstRecordOffset + current_record * header.m_uRecordSize);

		uint8_t delete_flag;
		handle->Read(&delete_flag, 1);
		handle->Read(record_data.data(), header.m_uRecordSize - 1);

		// '*' means deleted, ' ' means active
		if (delete_flag == '*') {
			current_record++;
			continue;
		}

		for (idx_t i = 0; i < column_ids.size(); i++) {
			output.data[i].SetValue(output_idx, ReadValue(fields[column_ids[i]], record_data));
		}
		current_record++;
		output_idx++;
		return true;
	}
	return false;
}

} // namespace duckdb
