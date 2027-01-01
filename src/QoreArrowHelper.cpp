/* -*- mode: c++; indent-tabs-mode: nil -*- */
/** @file QoreArrowHelper.cpp Arrow <-> Qore data conversion implementation */
/*
    Qore grpc module

    Copyright (C) 2026 Qore Technologies, s.r.o.

    Permission is hereby granted, free of charge, to any person obtaining a
    copy of this software and associated documentation files (the "Software"),
    to deal in the Software without restriction, including without limitation
    the rights to use, copy, modify, merge, publish, distribute, sublicense,
    and/or sell copies of the Software, and to permit persons to whom the
    Software is furnished to do so, subject to the following conditions:

    The above copyright notice and this permission notice shall be included in
    all copies or substantial portions of the Software.

    THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
    IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
    FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
    AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
    LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
    FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
    DEALINGS IN THE SOFTWARE.
*/

#include "QoreArrowHelper.h"
#include "grpc-module.h"

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/extension_type.h>
#include <arrow/type.h>
#include <arrow/io/memory.h>
#ifdef QORE_GRPC_HAVE_ARROW_C_DATA_INTEROP
#include <arrow/c/bridge.h>
#endif
#include <arrow/ipc/dictionary.h>
#include <arrow/ipc/reader.h>
#include <arrow/ipc/writer.h>
#include <arrow/util/decimal.h>
#include <arrow/util/float16.h>

#include <cctype>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <utility>
#include <vector>

namespace {

static std::shared_ptr<arrow::Buffer> wrapBinaryAsArrowBuffer(const BinaryNode* data,
        const char* label, ExceptionSink* xsink) {
    assert(data);
    if (data->size() > static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
        xsink->raiseException("ARROW-IPC-ERROR",
            "%s is too large: " QLLD " bytes exceeds the maximum supported size",
            label, static_cast<int64>(data->size()));
        return nullptr;
    }

    data->ref();
    std::shared_ptr<const BinaryNode> owner(data,
        [](const BinaryNode* owner) { const_cast<BinaryNode*>(owner)->deref(nullptr); });
    return std::shared_ptr<arrow::Buffer>(
        new arrow::Buffer(static_cast<const uint8_t*>(data->getPtr()), static_cast<int64_t>(data->size())),
        [owner = std::move(owner)](arrow::Buffer* buffer) {
            (void)owner;
            delete buffer;
        });
}

static std::string arrowTimeUnitName(arrow::TimeUnit::type unit) {
    switch (unit) {
        case arrow::TimeUnit::SECOND:
            return "s";
        case arrow::TimeUnit::MILLI:
            return "ms";
        case arrow::TimeUnit::MICRO:
            return "us";
        case arrow::TimeUnit::NANO:
            return "ns";
    }
    return "us";
}

static arrow::TimeUnit::type arrowTimeUnitFromName(const std::string& unit) {
    if (unit == "s" || unit == "second") {
        return arrow::TimeUnit::SECOND;
    }
    if (unit == "ms" || unit == "milli") {
        return arrow::TimeUnit::MILLI;
    }
    if (unit == "ns" || unit == "nano") {
        return arrow::TimeUnit::NANO;
    }
    return arrow::TimeUnit::MICRO;
}

static bool arrowTypeIsMicrosecondTemporal(const std::shared_ptr<arrow::DataType>& type) {
    if (type->id() == arrow::Type::TIMESTAMP) {
        return std::static_pointer_cast<arrow::TimestampType>(type)->unit() == arrow::TimeUnit::MICRO;
    }
    if (type->id() == arrow::Type::DURATION) {
        return std::static_pointer_cast<arrow::DurationType>(type)->unit() == arrow::TimeUnit::MICRO;
    }
    return false;
}

//! The largest size of a fixed-size binary value: Arrow handles its size in bits as a 32-bit integer
static constexpr int32_t max_fixed_size_binary = std::numeric_limits<int32_t>::max() / 8;

//! The maximum size in bytes of the storage that Arrow fills for the null values of a column
/** Arrow stores a null value of a type with a fixed size with its full size.
*/
static constexpr int64_t max_null_bytes = std::numeric_limits<int32_t>::max();

//! Returns a decimal type or nullptr with an exception if the precision or the scale is invalid
/** The factory functions arrow::decimal128() and arrow::decimal256() can only be used with valid arguments.
*/
static std::shared_ptr<arrow::DataType> makeDecimalType(bool wide, int32_t precision, int32_t scale,
        ExceptionSink* xsink) {
    const char* name = wide ? "decimal256" : "decimal128";
    int32_t max = wide ? arrow::Decimal256Type::kMaxPrecision : arrow::Decimal128Type::kMaxPrecision;
    if (precision < 1 || precision > max) {
        xsink->raiseException("ARROW-TYPE-ERROR", "invalid %s precision %d; expecting 1 - %d", name, precision, max);
        return nullptr;
    }
    if (scale < -max || scale > max) {
        xsink->raiseException("ARROW-TYPE-ERROR", "invalid %s scale %d; expecting %d - %d", name, scale, -max, max);
        return nullptr;
    }
    auto result = wide ? arrow::Decimal256Type::Make(precision, scale) : arrow::Decimal128Type::Make(precision, scale);
    if (!result.ok()) {
        xsink->raiseException("ARROW-TYPE-ERROR", "invalid %s type: %s", name, result.status().ToString().c_str());
        return nullptr;
    }
    return std::move(result).ValueUnsafe();
}

//! Returns a fixed-size binary type or nullptr with an exception if the size is invalid
static std::shared_ptr<arrow::DataType> makeFixedSizeBinaryType(int32_t size, ExceptionSink* xsink) {
    if (size < 0 || size > max_fixed_size_binary) {
        xsink->raiseException("ARROW-TYPE-ERROR", "invalid fixed_size_binary size %d; expecting 0 - %d", size,
            max_fixed_size_binary);
        return nullptr;
    }
    auto result = arrow::FixedSizeBinaryType::Make(size);
    if (!result.ok()) {
        xsink->raiseException("ARROW-TYPE-ERROR", "invalid fixed_size_binary type: %s",
            result.status().ToString().c_str());
        return nullptr;
    }
    return std::move(result).ValueUnsafe();
}

//! Gets the seconds of a time of day; returns false with an exception if the date is not within one day
/** Only a relative date can have a time that is negative or longer than one day.
*/
static bool getSecondsOfDay(const qore_tm& info, const char* column, size_t row, int64_t& secs, ExceptionSink* xsink) {
    secs = static_cast<int64_t>(info.hour) * 3600 + static_cast<int64_t>(info.minute) * 60 + info.second;
    if (secs < 0 || secs >= 86400 || info.us < 0 || info.us >= 1000000) {
        xsink->raiseException("ARROW-TYPE-ERROR", "a value in row %zu of column '%s' is not a time of day", row,
            column);
        return false;
    }
    return true;
}

//! Days from 1970-01-01 to the given date of the proleptic Gregorian calendar (H. Hinnant's days_from_civil())
static constexpr int64_t daysFromCivil(int64_t y, int64_t m, int64_t d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const int64_t yoe = y - era * 400;
    const int64_t doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + d - 1;
    const int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + doe - 719468;
}

static_assert(daysFromCivil(1970, 1, 1) == 0, "1970-01-01");
static_assert(daysFromCivil(1600, 1, 1) == -135140, "1600-01-01");
static_assert(daysFromCivil(2300, 1, 1) == 120530, "2300-01-01");

//! Gets the days since the Unix epoch of the date in its own time zone
static int64_t getEpochDays(const DateTimeNode& dt) {
    qore_tm info;
    dt.getInfo(info);
    return daysFromCivil(info.year, info.month, info.day);
}

//! Gets the time since the Unix epoch in the given unit
/** @return false if the value is out of the range of a 64-bit integer
*/
static bool getEpochValue(const DateTimeNode& dt, arrow::TimeUnit::type unit, int64_t& value) {
    __int128 secs = dt.getEpochSecondsUTC();
    int us = dt.getMicrosecond();
    __int128 v = 0;
    switch (unit) {
        case arrow::TimeUnit::SECOND:
            v = secs;
            break;
        case arrow::TimeUnit::MILLI:
            v = secs * 1000 + us / 1000;
            break;
        case arrow::TimeUnit::MICRO:
            v = secs * 1000000 + us;
            break;
        case arrow::TimeUnit::NANO:
            v = (secs * 1000000 + us) * 1000;
            break;
    }
    value = static_cast<int64_t>(v);
    return value == v;
}

//! Gets the duration in the given unit
/** The date must be relative.  Each function of the date returns the whole duration in its unit, or the limit of a
    64-bit integer if the duration is beyond it; a value at the limit is therefore out of range, too.

    @return false if the value is out of the range of a 64-bit integer
*/
static bool getDurationValue(const DateTimeNode& dt, arrow::TimeUnit::type unit, int64_t& value) {
    switch (unit) {
        case arrow::TimeUnit::SECOND:
            value = dt.getRelativeSeconds();
            break;
        case arrow::TimeUnit::MILLI:
            value = dt.getRelativeMilliseconds();
            break;
        case arrow::TimeUnit::MICRO:
            value = dt.getRelativeMicroseconds();
            break;
        case arrow::TimeUnit::NANO:
            if (__builtin_mul_overflow(static_cast<int64_t>(dt.getRelativeMicroseconds()), 1000, &value)) {
                return false;
            }
            break;
    }
    return value != std::numeric_limits<int64_t>::min() && value != std::numeric_limits<int64_t>::max();
}

//! Raises the exception for a date that is out of the range of the type of its column; returns false
static bool raiseDateRange(const arrow::DataType& type, const char* column, size_t row, ExceptionSink* xsink) {
    xsink->raiseException("ARROW-TYPE-ERROR", "the date in row %zu of column '%s' is out of the range of the Arrow "
        "type '%s'", row, column, type.ToString().c_str());
    return false;
}

//! Raises the exception for a relative date (a duration) in a column of calendar dates; returns false
static bool raiseRelativeDate(const arrow::DataType& type, const char* column, size_t row, ExceptionSink* xsink) {
    xsink->raiseException("ARROW-TYPE-ERROR", "the date in row %zu of column '%s' is a relative date; the Arrow type "
        "'%s' needs an absolute date", row, column, type.ToString().c_str());
    return false;
}

//! Raises the exception for an absolute date in a column of durations; returns false
static bool raiseAbsoluteDate(const arrow::DataType& type, const char* column, size_t row, ExceptionSink* xsink) {
    xsink->raiseException("ARROW-TYPE-ERROR", "the date in row %zu of column '%s' is an absolute date; the Arrow type "
        "'%s' needs a relative date", row, column, type.ToString().c_str());
    return false;
}

//! Splits a type string into its name and its parameters
/** @param type_name the type string, such as \c "timestamp[us]"
    @param base the name of the type, such as \c "timestamp"
    @param brackets the opening and the closing bracket of the parameters
    @param params the text between the brackets
    @param has_params set to true if there are brackets

    @return true if \a type_name is \a base with or without parameters; false if it is another type, or, with an
    exception, if the closing bracket is missing or is not the last character
*/
static bool splitTypeName(const std::string& type_name, const std::string& base, const char* brackets,
        std::string& params, bool& has_params, ExceptionSink* xsink) {
    if (type_name.compare(0, base.size(), base)) {
        return false;
    }
    has_params = type_name.size() > base.size();
    if (!has_params) {
        return true;
    }
    if (type_name[base.size()] != brackets[0]) {
        return false;
    }
    if (type_name.find(brackets[1]) != type_name.size() - 1) {
        xsink->raiseException("ARROW-TYPE-ERROR", "malformed %s type: %s", base.c_str(), type_name.c_str());
        return false;
    }
    params = type_name.substr(base.size() + 1, type_name.size() - base.size() - 2);
    return true;
}

//! Converts a parameter of a type string to an integer; returns false with an exception if it is not a 32-bit integer
static bool parseTypeInt(const std::string& param, const std::string& type_name, int32_t& value,
        ExceptionSink* xsink) {
    const char* start = param.c_str();
    char* end;
    errno = 0;
    long long v = strtoll(start, &end, 10);
    bool ok = end != start && !errno && v >= std::numeric_limits<int32_t>::min()
        && v <= std::numeric_limits<int32_t>::max();
    while (isspace(static_cast<unsigned char>(*end))) {
        ++end;
    }
    if (!ok || end != start + param.size()) {
        xsink->raiseException("ARROW-TYPE-ERROR", "invalid parameter '%s' in type '%s'; expecting a 32-bit integer",
            start, type_name.c_str());
        return false;
    }
    value = static_cast<int32_t>(v);
    return true;
}

//! Converts the time unit of a type string; returns false with an exception if the type has no such unit
static bool parseTypeUnit(const std::string& param, const std::string& type_name,
        std::initializer_list<arrow::TimeUnit::type> units, arrow::TimeUnit::type& unit, ExceptionSink* xsink) {
    for (arrow::TimeUnit::type u : units) {
        if (param == arrowTimeUnitName(u)) {
            unit = u;
            return true;
        }
    }
    xsink->raiseException("ARROW-TYPE-ERROR", "invalid time unit '%s' in type '%s'", param.c_str(),
        type_name.c_str());
    return false;
}

//! Returns the approximate size in bytes that Arrow fills for a null value of the type, at most max_null_bytes + 1
static int64_t getNullSize(const arrow::DataType& type) {
    // each factor is less than 2^32, so that no product or sum can overflow
    int64_t size = 1;
    switch (type.id()) {
        case arrow::Type::FIXED_SIZE_BINARY:
            size += static_cast<const arrow::FixedSizeBinaryType&>(type).byte_width();
            break;
        case arrow::Type::FIXED_SIZE_LIST: {
            const auto& list_type = static_cast<const arrow::FixedSizeListType&>(type);
            size += list_type.list_size() * getNullSize(*list_type.value_type());
            break;
        }
        case arrow::Type::STRUCT:
        // a schema read from IPC data can also have the following types; a null is stored in one child or in each of them
        case arrow::Type::SPARSE_UNION:
        case arrow::Type::DENSE_UNION:
        case arrow::Type::RUN_END_ENCODED:
            for (int i = 0; i < type.num_fields() && size <= max_null_bytes; ++i) {
                size += getNullSize(*type.field(i)->type());
            }
            break;
        case arrow::Type::EXTENSION:
            return getNullSize(*static_cast<const arrow::ExtensionType&>(type).storage_type());
        case arrow::Type::DECIMAL128:
        case arrow::Type::DECIMAL256:
            size = static_cast<const arrow::DecimalType&>(type).byte_width();
            break;
        default:
            size = 8;
            break;
    }
    return size > max_null_bytes ? max_null_bytes + 1 : size;
}

//! Appends a null value; null_bytes is the size of the null values of the column so far
static bool appendNull(arrow::ArrayBuilder* builder, const arrow::DataType& type, const char* column, size_t row,
        int64_t& null_bytes, ExceptionSink* xsink) {
    null_bytes += getNullSize(type);
    if (null_bytes > max_null_bytes) {
        xsink->raiseException("ARROW-BUILD-ERROR", "the null values up to row %zu of column '%s' with type %s need "
            "more than the maximum of " QLLD " bytes", row, column, type.ToString().c_str(),
            static_cast<int64>(max_null_bytes));
        return false;
    }
    auto status = builder->AppendNull();
    if (!status.ok()) {
        xsink->raiseException("ARROW-BUILD-ERROR",
            "failed to append null: %s", status.ToString().c_str());
        return false;
    }
    return true;
}

//! Checks the fields of a schema that was read from IPC data
/** The types get the same limits as types made from field definitions.

    @return true if OK, false with an exception
*/
static bool checkSchemaFields(const arrow::Schema& schema, int max_depth, ExceptionSink* xsink) {
    // a list instead of recursive calls, as the depth is what is checked
    std::vector<std::pair<const arrow::DataType*, int>> todo;
    for (const auto& field : schema.fields()) {
        todo.emplace_back(field->type().get(), 1);
    }
    size_t count = 0;
    while (!todo.empty()) {
        if (++count % 100 == 0 && qore_check_cancel(xsink, "checking Arrow schema fields")) {
            return false;
        }
        auto [type, depth] = todo.back();
        todo.pop_back();
        if (depth > max_depth) {
            xsink->raiseException("ARROW-IPC-ERROR", "the fields of the schema are nested deeper than the maximum of "
                "%d levels", max_depth);
            return false;
        }
        bool ok = true;
        switch (type->id()) {
            case arrow::Type::DECIMAL128:
            case arrow::Type::DECIMAL256: {
                const auto& dec_type = static_cast<const arrow::DecimalType&>(*type);
                int32_t max = type->id() == arrow::Type::DECIMAL128 ? 38 : 76;
                ok = dec_type.precision() >= 1 && dec_type.precision() <= max && dec_type.scale() >= -max
                    && dec_type.scale() <= max;
                break;
            }
            case arrow::Type::FIXED_SIZE_BINARY: {
                int32_t size = static_cast<const arrow::FixedSizeBinaryType&>(*type).byte_width();
                ok = size >= 0 && size <= max_fixed_size_binary;
                break;
            }
            case arrow::Type::FIXED_SIZE_LIST:
                ok = static_cast<const arrow::FixedSizeListType&>(*type).list_size() >= 0;
                break;
            case arrow::Type::DICTIONARY:
                todo.emplace_back(static_cast<const arrow::DictionaryType&>(*type).value_type().get(), depth + 1);
                break;
            case arrow::Type::EXTENSION:
                todo.emplace_back(static_cast<const arrow::ExtensionType&>(*type).storage_type().get(), depth + 1);
                break;
            default:
                break;
        }
        if (!ok) {
            xsink->raiseException("ARROW-IPC-ERROR", "the schema has a column type with invalid parameters");
            return false;
        }
        for (const auto& child : type->fields()) {
            todo.emplace_back(child->type().get(), depth + 1);
        }
    }
    return true;
}

//! The default maximum size in bytes of the uncompressed data of a record batch read
static constexpr int64_t default_max_uncompressed_size = 1024 * 1024 * 1024;

//! The default maximum size in bytes of the values that one call converts from a record batch read
static constexpr int64_t default_max_converted_size = static_cast<int64_t>(2) * 1024 * 1024 * 1024;

//! Returns a limit from an ArrowReadOptions hash; no limit is returned as the greatest value
static int64_t getReadLimit(const QoreHashNode* options, const char* key, int64_t default_value) {
    QoreValue v = options ? options->getKeyValue(key) : QoreValue();
    if (v.isNullOrNothing()) {
        return default_value;
    }
    int64_t limit = v.getAsBigInt();
    return limit > 0 ? limit : std::numeric_limits<int64_t>::max();
}

//! The memory pool for reading record batches: the default pool with a limit for the batch that the thread reads
/** The buffers of a batch give their memory back to the pool that they came from, at any time and in any thread, so
    there is one pool that is never deleted, and only the limit belongs to the batch.
*/
class ReadMemoryPool : public arrow::MemoryPool {
public:
    //! Sets the limit for the current thread until the object is deleted
    class LimitHelper {
    public:
        LimitHelper(int64_t limit) {
            remaining = limit;
        }

        ~LimitHelper() {
            remaining = std::numeric_limits<int64_t>::max();
        }

        LimitHelper(const LimitHelper&) = delete;
        LimitHelper& operator=(const LimitHelper&) = delete;
    };

    static ReadMemoryPool* get() {
        static ReadMemoryPool* pool = new ReadMemoryPool;
        return pool;
    }

    using arrow::MemoryPool::Allocate;
    using arrow::MemoryPool::Free;
    using arrow::MemoryPool::Reallocate;

    arrow::Status Allocate(int64_t size, int64_t alignment, uint8_t** out) override {
        ARROW_RETURN_NOT_OK(take(size));
        return pool->Allocate(size, alignment, out);
    }

    arrow::Status Reallocate(int64_t old_size, int64_t new_size, int64_t alignment, uint8_t** ptr) override {
        if (new_size > old_size) {
            ARROW_RETURN_NOT_OK(take(new_size - old_size));
        }
        return pool->Reallocate(old_size, new_size, alignment, ptr);
    }

    void Free(uint8_t* buffer, int64_t size, int64_t alignment) override {
        pool->Free(buffer, size, alignment);
    }

    int64_t bytes_allocated() const override {
        return pool->bytes_allocated();
    }

    int64_t total_bytes_allocated() const override {
        return pool->total_bytes_allocated();
    }

    int64_t num_allocations() const override {
        return pool->num_allocations();
    }

    std::string backend_name() const override {
        return pool->backend_name();
    }

private:
    arrow::MemoryPool* pool = arrow::default_memory_pool();
    static thread_local int64_t remaining;

    ReadMemoryPool() = default;

    static arrow::Status take(int64_t size) {
        if (size > remaining) {
            return arrow::Status::CapacityError("the uncompressed data exceeds the maximum size");
        }
        if (size > 0) {
            remaining -= size;
        }
        return arrow::Status::OK();
    }
};

thread_local int64_t ReadMemoryPool::remaining = std::numeric_limits<int64_t>::max();

//! Converts a value to a decimal value with the scale and the precision of the column
template<typename T>
static bool getDecimalValue(const QoreValue val, const char* name, const arrow::DataType& type, T& dec_val,
        ExceptionSink* xsink) {
    int32_t precision = static_cast<const arrow::DecimalType&>(type).precision();
    int32_t scale = static_cast<const arrow::DecimalType&>(type).scale();
    QoreStringValueHelper str(val, QCS_UTF8, xsink);
    if (*xsink) {
        return false;
    }
    int32_t out_precision, out_scale;
    auto parse_status = T::FromString(std::string(str->c_str(), str->size()), &dec_val, &out_precision, &out_scale);
    if (!parse_status.ok()) {
        xsink->raiseException("ARROW-TYPE-ERROR",
            "failed to parse %s value '%s': %s", name, str->c_str(), parse_status.ToString().c_str());
        return false;
    }
    // zero is the same with any scale
    if (dec_val == T(0)) {
        return true;
    }
    // Rescale() can only be used with a difference that is not greater than the maximum scale
    int64_t diff = static_cast<int64_t>(scale) - out_scale;
    if (diff < -T::kMaxScale || diff > T::kMaxScale) {
        xsink->raiseException("ARROW-TYPE-ERROR",
            "failed to rescale %s value '%s' from scale %d to %d", name, str->c_str(), out_scale, scale);
        return false;
    }
    if (diff) {
        auto rescale_result = dec_val.Rescale(out_scale, scale);
        if (!rescale_result.ok()) {
            xsink->raiseException("ARROW-TYPE-ERROR",
                "failed to rescale %s value: %s", name, rescale_result.status().ToString().c_str());
            return false;
        }
        dec_val = std::move(rescale_result).ValueUnsafe();
    }
    if (!dec_val.FitsInPrecision(precision)) {
        xsink->raiseException("ARROW-TYPE-ERROR",
            "%s value '%s' has more digits than the precision %d of its column", name, str->c_str(), precision);
        return false;
    }
    return true;
}

#ifdef QORE_GRPC_HAVE_COLUMNAR_RESULT_V2
#ifdef QORE_GRPC_HAVE_ARROW_C_DATA_INTEROP
static bool arrowTypeSupportsQoreCDataImport(const std::shared_ptr<arrow::DataType>& type, ExceptionSink* xsink) {
    switch (type->id()) {
        case arrow::Type::BOOL:
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::INT64:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        case arrow::Type::STRING:
        case arrow::Type::LARGE_STRING:
        case arrow::Type::DECIMAL128:
            return true;

        case arrow::Type::TIMESTAMP:
        case arrow::Type::DURATION:
#ifdef QORE_GRPC_HAVE_ARROW_C_DATA_TEMPORAL_BUFFERS
            return arrowTypeIsMicrosecondTemporal(type);
#else
            return false;
#endif

        case arrow::Type::LIST:
            return arrowTypeSupportsQoreCDataImport(
                std::static_pointer_cast<arrow::ListType>(type)->value_type(), xsink);

        case arrow::Type::LARGE_LIST:
            return arrowTypeSupportsQoreCDataImport(
                std::static_pointer_cast<arrow::LargeListType>(type)->value_type(), xsink);

        case arrow::Type::STRUCT: {
            auto struct_type = std::static_pointer_cast<arrow::StructType>(type);
            for (int i = 0; i < struct_type->num_fields(); ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "checking Arrow C Data import support")) {
                    return false;
                }
                if (!arrowTypeSupportsQoreCDataImport(struct_type->field(i)->type(), xsink)) {
                    return false;
                }
            }
            return true;
        }

        default:
            return false;
    }
}

static bool recordBatchSupportsQoreCDataImport(const std::shared_ptr<arrow::RecordBatch>& batch,
        ExceptionSink* xsink) {
    for (int i = 0; i < batch->num_columns(); ++i) {
        if (i && !(i % 100) && qore_check_cancel(xsink, "checking Arrow C Data RecordBatch support")) {
            return false;
        }
        if (!arrowTypeSupportsQoreCDataImport(batch->schema()->field(i)->type(), xsink)) {
            return false;
        }
    }
    return true;
}

static bool bufferTypeSupportsQoreCDataExport(QoreBufferElementType type) {
    switch (type) {
        case QoreBufferElementType::Int8:
        case QoreBufferElementType::Int16:
        case QoreBufferElementType::Int32:
        case QoreBufferElementType::Int64:
        case QoreBufferElementType::Float32:
        case QoreBufferElementType::Float64:
        case QoreBufferElementType::Bool:
        case QoreBufferElementType::String:
        case QoreBufferElementType::Decimal128:
            return true;
        default:
            return false;
    }
}

static bool columnarDescriptorSupportsQoreCDataExport(const QoreColumnarTypeDescriptor& desc,
        ExceptionSink* xsink, QoreBufferElementType data_buffer_type = QoreBufferElementType::Invalid) {
    QoreBufferElementType buffer_type = desc.buffer_type != QoreBufferElementType::Invalid
        ? desc.buffer_type
        : data_buffer_type;

    if (desc.kind == QoreColumnarTypeKind::Date || desc.kind == QoreColumnarTypeKind::Timestamp
            || desc.kind == QoreColumnarTypeKind::Duration) {
#ifdef QORE_GRPC_HAVE_ARROW_C_DATA_TEMPORAL_BUFFERS
        return buffer_type == QoreBufferElementType::Invalid || buffer_type == QoreBufferElementType::Int64;
#else
        return false;
#endif
    }

    if (buffer_type != QoreBufferElementType::Invalid) {
        return bufferTypeSupportsQoreCDataExport(buffer_type);
    }

    switch (desc.kind) {
        case QoreColumnarTypeKind::Bool:
        case QoreColumnarTypeKind::Int:
        case QoreColumnarTypeKind::Float:
        case QoreColumnarTypeKind::String:
        case QoreColumnarTypeKind::Decimal128:
            return true;

        case QoreColumnarTypeKind::Auto:
            return false;

        case QoreColumnarTypeKind::List:
        case QoreColumnarTypeKind::LargeList:
            return desc.children.size() == 1 && columnarDescriptorSupportsQoreCDataExport(desc.children[0], xsink);

        case QoreColumnarTypeKind::Struct:
            for (size_t i = 0; i < desc.children.size(); ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "checking Arrow C Data ColumnarResult support")) {
                    return false;
                }
                if (!columnarDescriptorSupportsQoreCDataExport(desc.children[i], xsink)) {
                    return false;
                }
            }
            return true;

        default:
            return false;
    }
}

static bool columnarResultSupportsQoreCDataExport(const QoreColumnarResult* result, ExceptionSink* xsink) {
    for (size_t i = 0; i < result->numColumns(); ++i) {
        if (i && !(i % 100) && qore_check_cancel(xsink, "checking Arrow C Data ColumnarResult support")) {
            return false;
        }
        const QoreColumnarResult::Column* column = result->getColumn(i);
        assert(column);
        QoreBufferElementType buffer_type = QoreBufferElementType::Invalid;
        if (column->data.getType() == NT_BUFFER) {
            buffer_type = column->data.get<const QoreBufferNode>()->getElementType();
        }
        if (!columnarDescriptorSupportsQoreCDataExport(column->schema, xsink, buffer_type)) {
            return false;
        }
    }
    return true;
}
#endif

static QoreBufferElementType arrowTypeToBufferElementType(const std::shared_ptr<arrow::DataType>& type) {
    switch (type->id()) {
        case arrow::Type::INT8:
            return QoreBufferElementType::Int8;
        case arrow::Type::INT16:
            return QoreBufferElementType::Int16;
        case arrow::Type::INT32:
            return QoreBufferElementType::Int32;
        case arrow::Type::INT64:
            return QoreBufferElementType::Int64;
        case arrow::Type::FLOAT:
            return QoreBufferElementType::Float32;
        case arrow::Type::DOUBLE:
            return QoreBufferElementType::Float64;
        case arrow::Type::BOOL:
            return QoreBufferElementType::Bool;
        case arrow::Type::TIMESTAMP:
        case arrow::Type::DURATION:
#ifdef QORE_GRPC_HAVE_ARROW_C_DATA_TEMPORAL_BUFFERS
            return arrowTypeIsMicrosecondTemporal(type) ? QoreBufferElementType::Int64
                : QoreBufferElementType::Invalid;
#else
            return QoreBufferElementType::Invalid;
#endif
        default:
            return QoreBufferElementType::Invalid;
    }
}

static std::shared_ptr<arrow::DataType> bufferElementTypeToArrowType(QoreBufferElementType type) {
    switch (type) {
        case QoreBufferElementType::Int8:
            return arrow::int8();
        case QoreBufferElementType::Int16:
            return arrow::int16();
        case QoreBufferElementType::Int32:
            return arrow::int32();
        case QoreBufferElementType::Int64:
            return arrow::int64();
        case QoreBufferElementType::Float32:
            return arrow::float32();
        case QoreBufferElementType::Float64:
            return arrow::float64();
        case QoreBufferElementType::Bool:
            return arrow::boolean();
        case QoreBufferElementType::String:
            return arrow::utf8();
        case QoreBufferElementType::Invalid:
        default:
            return nullptr;
    }
}

static QoreColumnarTypeDescriptor arrowTypeToColumnarDescriptor(const std::string& name,
        const std::shared_ptr<arrow::DataType>& type, bool nullable, ExceptionSink* xsink) {
    QoreColumnarTypeDescriptor desc;
    desc.name = name;
    desc.nullable = nullable;
    desc.native_type = QoreArrowHelper::typeName(type);
    desc.buffer_type = arrowTypeToBufferElementType(type);

    switch (type->id()) {
        case arrow::Type::BOOL:
            desc.kind = QoreColumnarTypeKind::Bool;
            desc.column_type = QoreColumnarColumnType::Bool;
            break;
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::INT64:
        case arrow::Type::UINT8:
        case arrow::Type::UINT16:
        case arrow::Type::UINT32:
        case arrow::Type::UINT64:
            desc.kind = QoreColumnarTypeKind::Int;
            desc.column_type = QoreColumnarColumnType::Int;
            break;
        case arrow::Type::HALF_FLOAT:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
            desc.kind = QoreColumnarTypeKind::Float;
            desc.column_type = QoreColumnarColumnType::Float;
            break;
        case arrow::Type::STRING:
        case arrow::Type::LARGE_STRING:
            desc.kind = QoreColumnarTypeKind::String;
            desc.column_type = QoreColumnarColumnType::String;
            break;
        case arrow::Type::BINARY:
        case arrow::Type::LARGE_BINARY:
        case arrow::Type::FIXED_SIZE_BINARY:
            desc.kind = QoreColumnarTypeKind::Binary;
            desc.column_type = QoreColumnarColumnType::Binary;
            if (type->id() == arrow::Type::FIXED_SIZE_BINARY) {
                desc.fixed_size = std::static_pointer_cast<arrow::FixedSizeBinaryType>(type)->byte_width();
            }
            break;
        case arrow::Type::DATE32:
        case arrow::Type::DATE64:
            desc.kind = QoreColumnarTypeKind::Date;
            desc.column_type = QoreColumnarColumnType::Date;
            break;
        case arrow::Type::TIMESTAMP: {
            auto ts_type = std::static_pointer_cast<arrow::TimestampType>(type);
            desc.kind = QoreColumnarTypeKind::Timestamp;
            desc.column_type = QoreColumnarColumnType::Date;
            desc.time_unit = arrowTimeUnitName(ts_type->unit());
            desc.timezone = ts_type->timezone();
            break;
        }
        case arrow::Type::TIME32:
            desc.kind = QoreColumnarTypeKind::Date;
            desc.column_type = QoreColumnarColumnType::Date;
            desc.time_unit = arrowTimeUnitName(std::static_pointer_cast<arrow::Time32Type>(type)->unit());
            break;
        case arrow::Type::TIME64:
            desc.kind = QoreColumnarTypeKind::Date;
            desc.column_type = QoreColumnarColumnType::Date;
            desc.time_unit = arrowTimeUnitName(std::static_pointer_cast<arrow::Time64Type>(type)->unit());
            break;
        case arrow::Type::DURATION: {
            auto dur_type = std::static_pointer_cast<arrow::DurationType>(type);
            desc.kind = QoreColumnarTypeKind::Duration;
            desc.column_type = QoreColumnarColumnType::Date;
            desc.time_unit = arrowTimeUnitName(dur_type->unit());
            break;
        }
        case arrow::Type::DECIMAL128: {
            auto dec_type = std::static_pointer_cast<arrow::Decimal128Type>(type);
            desc.kind = QoreColumnarTypeKind::Decimal128;
            desc.column_type = QoreColumnarColumnType::Number;
            desc.precision = dec_type->precision();
            desc.scale = dec_type->scale();
            break;
        }
        case arrow::Type::DECIMAL256: {
            auto dec_type = std::static_pointer_cast<arrow::Decimal256Type>(type);
            desc.kind = QoreColumnarTypeKind::Number;
            desc.column_type = QoreColumnarColumnType::Number;
            desc.precision = dec_type->precision();
            desc.scale = dec_type->scale();
            break;
        }
        case arrow::Type::LIST:
            desc.kind = QoreColumnarTypeKind::List;
            desc.column_type = QoreColumnarColumnType::Auto;
            break;
        case arrow::Type::LARGE_LIST:
            desc.kind = QoreColumnarTypeKind::LargeList;
            desc.column_type = QoreColumnarColumnType::Auto;
            break;
        case arrow::Type::FIXED_SIZE_LIST:
            desc.kind = QoreColumnarTypeKind::FixedSizeList;
            desc.column_type = QoreColumnarColumnType::Auto;
            desc.fixed_size = std::static_pointer_cast<arrow::FixedSizeListType>(type)->list_size();
            break;
        case arrow::Type::STRUCT:
            desc.kind = QoreColumnarTypeKind::Struct;
            desc.column_type = QoreColumnarColumnType::Auto;
            break;
        case arrow::Type::MAP: {
            auto map_type = std::static_pointer_cast<arrow::MapType>(type);
            desc.kind = QoreColumnarTypeKind::Map;
            desc.column_type = QoreColumnarColumnType::Auto;
            desc.children.push_back(arrowTypeToColumnarDescriptor("key", map_type->key_type(), false, xsink));
            desc.children.push_back(arrowTypeToColumnarDescriptor("item", map_type->item_type(), true, xsink));
            return desc;
        }
        case arrow::Type::DICTIONARY: {
            auto dict_type = std::static_pointer_cast<arrow::DictionaryType>(type);
            desc.kind = QoreColumnarTypeKind::Dictionary;
            desc.column_type = QoreColumnarColumnType::Auto;
            desc.dictionary_index_type = QoreArrowHelper::typeName(dict_type->index_type());
            desc.children.push_back(arrowTypeToColumnarDescriptor("dictionary", dict_type->value_type(), true, xsink));
            return desc;
        }
        case arrow::Type::NA:
        default:
            desc.kind = QoreColumnarTypeKind::Auto;
            desc.column_type = QoreColumnarColumnType::Auto;
            break;
    }

    for (int i = 0; i < type->num_fields(); ++i) {
        if (i && !(i % 100) && xsink && qore_check_cancel(xsink, "building ColumnarResult schema from Arrow")) {
            return desc;
        }
        auto child = type->field(i);
        desc.children.push_back(arrowTypeToColumnarDescriptor(child->name(), child->type(), child->nullable(),
            xsink));
    }
    return desc;
}

static QoreColumnarTypeDescriptor arrowFieldToColumnarDescriptor(const std::shared_ptr<arrow::Field>& field,
        ExceptionSink* xsink) {
    return arrowTypeToColumnarDescriptor(field->name(), field->type(), field->nullable(), xsink);
}

static std::shared_ptr<arrow::DataType> columnarDescriptorToArrowType(
        const QoreColumnarTypeDescriptor& desc, ExceptionSink* xsink);

static std::shared_ptr<arrow::Field> columnarDescriptorToArrowField(
        const QoreColumnarTypeDescriptor& desc, const std::string& fallback_name, ExceptionSink* xsink) {
    std::string name = desc.name.empty() ? fallback_name : desc.name;
    auto type = columnarDescriptorToArrowType(desc, xsink);
    if (!type) {
        return nullptr;
    }
    return arrow::field(name, type, desc.nullable);
}

static arrow::FieldVector columnarChildrenToArrowFields(const QoreColumnarTypeDescriptor& desc,
        ExceptionSink* xsink) {
    arrow::FieldVector fields;
    fields.reserve(desc.children.size());
    for (size_t i = 0; i < desc.children.size(); ++i) {
        if (i && !(i % 100) && qore_check_cancel(xsink, "building Arrow schema children")) {
            return {};
        }
        auto child = columnarDescriptorToArrowField(desc.children[i],
            desc.children[i].name.empty() ? "item" : desc.children[i].name, xsink);
        if (!child) {
            return {};
        }
        fields.push_back(child);
    }
    return fields;
}

static std::shared_ptr<arrow::DataType> columnarDescriptorToArrowType(
        const QoreColumnarTypeDescriptor& desc, ExceptionSink* xsink) {
    switch (desc.kind) {
        case QoreColumnarTypeKind::Date:
        case QoreColumnarTypeKind::Timestamp:
            return arrow::timestamp(arrowTimeUnitFromName(desc.time_unit), desc.timezone);
        case QoreColumnarTypeKind::Duration:
            return arrow::duration(arrowTimeUnitFromName(desc.time_unit));
        default:
            break;
    }

    if (desc.buffer_type != QoreBufferElementType::Invalid) {
        auto type = bufferElementTypeToArrowType(desc.buffer_type);
        if (type) {
            return type;
        }
    }

    switch (desc.kind) {
        case QoreColumnarTypeKind::Bool:
            return arrow::boolean();
        case QoreColumnarTypeKind::Int:
            return arrow::int64();
        case QoreColumnarTypeKind::Float:
            return arrow::float64();
        case QoreColumnarTypeKind::Number:
            return makeDecimalType(false, desc.precision > 0 ? desc.precision : 38,
                desc.precision > 0 ? desc.scale : 10, xsink);
        case QoreColumnarTypeKind::String:
            return arrow::utf8();
        case QoreColumnarTypeKind::Decimal128:
            return makeDecimalType(false, desc.precision > 0 ? desc.precision : 38,
                desc.scale, xsink);
        case QoreColumnarTypeKind::Binary:
            return desc.fixed_size > 0 ? makeFixedSizeBinaryType(desc.fixed_size, xsink) : arrow::binary();
        case QoreColumnarTypeKind::List: {
            auto child = desc.children.empty()
                ? arrow::field("item", arrow::utf8(), true)
                : columnarDescriptorToArrowField(desc.children[0], "item", xsink);
            return child ? arrow::list(child) : nullptr;
        }
        case QoreColumnarTypeKind::LargeList: {
            auto child = desc.children.empty()
                ? arrow::field("item", arrow::utf8(), true)
                : columnarDescriptorToArrowField(desc.children[0], "item", xsink);
            return child ? arrow::large_list(child) : nullptr;
        }
        case QoreColumnarTypeKind::FixedSizeList: {
            if (desc.fixed_size <= 0) {
                xsink->raiseException("ARROW-SCHEMA-ERROR",
                    "fixed_size_list column '%s' requires a positive fixed_size", desc.name.c_str());
                return nullptr;
            }
            auto child = desc.children.empty()
                ? arrow::field("item", arrow::utf8(), true)
                : columnarDescriptorToArrowField(desc.children[0], "item", xsink);
            return child ? arrow::fixed_size_list(child, desc.fixed_size) : nullptr;
        }
        case QoreColumnarTypeKind::Struct:
        {
            auto fields = columnarChildrenToArrowFields(desc, xsink);
            if (*xsink) {
                return nullptr;
            }
            return arrow::struct_(fields);
        }
        case QoreColumnarTypeKind::Map: {
            auto key_type = arrow::utf8();
            auto item_type = arrow::utf8();
            if (desc.children.size() >= 1) {
                key_type = columnarDescriptorToArrowType(desc.children[0], xsink);
                if (!key_type) {
                    return nullptr;
                }
            }
            if (desc.children.size() >= 2) {
                item_type = columnarDescriptorToArrowType(desc.children[1], xsink);
                if (!item_type) {
                    return nullptr;
                }
            }
            return arrow::map(key_type, item_type);
        }
        case QoreColumnarTypeKind::Dictionary:
            if (!desc.children.empty()) {
                return columnarDescriptorToArrowType(desc.children[0], xsink);
            }
            return arrow::utf8();
        case QoreColumnarTypeKind::Auto:
        default:
            break;
    }

    switch (desc.column_type) {
        case QoreColumnarColumnType::Bool:
            return arrow::boolean();
        case QoreColumnarColumnType::Int:
            return arrow::int64();
        case QoreColumnarColumnType::Float:
            return arrow::float64();
        case QoreColumnarColumnType::Number:
            return makeDecimalType(false, desc.precision > 0 ? desc.precision : 38,
                desc.precision > 0 ? desc.scale : 10, xsink);
        case QoreColumnarColumnType::String:
            return arrow::utf8();
        case QoreColumnarColumnType::Date:
            return arrow::timestamp(arrow::TimeUnit::MICRO);
        case QoreColumnarColumnType::Binary:
            return arrow::binary();
        case QoreColumnarColumnType::Auto:
        default:
            return arrow::utf8();
    }
}

#ifdef QORE_GRPC_HAVE_EXTERNAL_BUFFER_STORAGE
static QoreBufferNode* arrowArrayToDenseBuffer(const std::shared_ptr<arrow::Array>& array,
        const std::shared_ptr<arrow::Field>& field, ExceptionSink* xsink) {
    QoreBufferElementType element_type = arrowTypeToBufferElementType(array->type());
    if (element_type == QoreBufferElementType::Invalid) {
        return nullptr;
    }

    if (!array->length()) {
        return new QoreBufferNode(element_type, field->nullable(), 0);
    }

    std::shared_ptr<arrow::ArrayData> data = array->data();
    if (!data || data->buffers.size() < 2 || !data->buffers[1]) {
        xsink->raiseException("ARROW-TYPE-ERROR",
            "Arrow column '%s' has no fixed-width data buffer", field->name().c_str());
        return nullptr;
    }

    const uint8_t* validity = data->buffers[0] ? data->buffers[0]->data() : nullptr;
    const uint8_t* values = data->buffers[1]->data();
    bool nullable = field->nullable() || array->null_count() > 0 || validity;
    std::shared_ptr<const void> owner(array, static_cast<const void*>(array.get()));
    return QoreBufferNode::wrapExternalStorage(element_type, nullable, static_cast<size_t>(array->offset()),
        static_cast<size_t>(array->length()), values, validity, std::move(owner), array->null_count(), xsink);
}

class QoreBufferArrowOwner {
public:
    DLLLOCAL QoreBufferArrowOwner(const QoreBufferNode* b) : buffer(const_cast<QoreBufferNode*>(b)) {
        buffer->ref();
    }

    DLLLOCAL ~QoreBufferArrowOwner() {
        ExceptionSink xsink;
        buffer->deref(&xsink);
    }

private:
    QoreBufferNode* buffer;
};

static std::shared_ptr<arrow::Buffer> makeQoreOwnedArrowBuffer(const QoreBufferNode* buffer,
        const uint8_t* data, int64_t size) {
    auto owner = std::make_shared<QoreBufferArrowOwner>(buffer);
    return std::shared_ptr<arrow::Buffer>(
        new arrow::Buffer(data, size),
        [owner](arrow::Buffer* p) {
            delete p;
        });
}

static int64_t bufferStorageByteSize(const QoreBufferNode* buffer) {
    if (buffer->getElementType() == QoreBufferElementType::Bool) {
        return static_cast<int64_t>((buffer->size() + 7) / 8);
    }
    return static_cast<int64_t>(qore_buffer_element_storage_size(buffer->getElementType()) * buffer->size());
}

static std::shared_ptr<arrow::Array> qoreBufferToArrowArray(const QoreBufferNode* buffer,
        const std::shared_ptr<arrow::DataType>& type, ExceptionSink* xsink) {
    if (arrowTypeToBufferElementType(type) != buffer->getElementType()) {
        return nullptr;
    }
    if (buffer->getRawDataBitOffset() || buffer->getRawValidityBitOffset()) {
        return nullptr;
    }

    std::vector<std::shared_ptr<arrow::Buffer>> buffers;
    int64_t null_count = 0;
    if (buffer->hasNullableElements()) {
        const uint8_t* validity = buffer->getRawValidityData();
        if (validity) {
            null_count = static_cast<int64_t>(buffer->size() - buffer->countValid(xsink));
            if (*xsink) {
                return nullptr;
            }
            buffers.push_back(makeQoreOwnedArrowBuffer(buffer, validity, static_cast<int64_t>((buffer->size() + 7) / 8)));
        } else {
            buffers.push_back(nullptr);
        }
    } else {
        buffers.push_back(nullptr);
    }

    const uint8_t* data = static_cast<const uint8_t*>(buffer->getRawData());
    if (buffer->size() && !data) {
        return nullptr;
    }
    buffers.push_back(makeQoreOwnedArrowBuffer(buffer, data, bufferStorageByteSize(buffer)));

    auto array_data = arrow::ArrayData::Make(type, static_cast<int64_t>(buffer->size()), std::move(buffers),
        null_count, 0);
    return arrow::MakeArray(array_data);
}
#else
static QoreBufferNode* arrowArrayToDenseBuffer(const std::shared_ptr<arrow::Array>&,
        const std::shared_ptr<arrow::Field>&, ExceptionSink*) {
    return nullptr;
}

static std::shared_ptr<arrow::Array> qoreBufferToArrowArray(const QoreBufferNode*,
        const std::shared_ptr<arrow::DataType>&, ExceptionSink*) {
    return nullptr;
}
#endif

#endif

} // namespace

int64_t QoreArrowBudget::getValueSize(const arrow::DataType& type) {
    switch (type.id()) {
        case arrow::Type::NA:
        case arrow::Type::BOOL:
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::INT64:
        case arrow::Type::UINT8:
        case arrow::Type::UINT16:
        case arrow::Type::UINT32:
        case arrow::Type::UINT64:
        case arrow::Type::HALF_FLOAT:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        case arrow::Type::DENSE_UNION:
        case arrow::Type::SPARSE_UNION:
            return sizeof(QoreValue);
        case arrow::Type::DECIMAL128:
        case arrow::Type::DECIMAL256:
            return sizeof(QoreValue) + number_size;
        case arrow::Type::STRUCT:
        case arrow::Type::MAP:
            return sizeof(QoreValue) + hash_size;
        case arrow::Type::DICTIONARY:
            return getValueSize(*static_cast<const arrow::DictionaryType&>(type).value_type());
        default:
            return sizeof(QoreValue) + node_size;
    }
}

//! Returns an integer; takes the size of its node from the budget first if it does not fit in a QoreValue
static QoreValue getIntValue(int64_t value, QoreArrowBudget& budget, ExceptionSink* xsink) {
    if (!QoreValue::fitsInline(value) && !budget.take(1, QoreArrowBudget::int_node_size, xsink)) {
        return QoreValue();
    }
    return static_cast<int64>(value);
}

//! Takes the size of the value of a union, which is not known from the type of the union
static bool takeUnionValue(const arrow::Array& child, QoreArrowBudget& budget, ExceptionSink* xsink) {
    return budget.take(1, QoreArrowBudget::getValueSize(*child.type()) - static_cast<int64_t>(sizeof(QoreValue)),
        xsink);
}

int64_t QoreArrowHelper::getMaxConvertedSize(const QoreHashNode* options) {
    return getReadLimit(options, "max_converted_size", default_max_converted_size);
}

QoreValue QoreArrowHelper::scalarToQore(const std::shared_ptr<arrow::Array>& array,
        int64_t index, QoreArrowBudget& budget, ExceptionSink* xsink) {
    if (array->IsNull(index)) {
        return QoreValue();
    }

    switch (array->type_id()) {
        case arrow::Type::BOOL:
            return std::static_pointer_cast<arrow::BooleanArray>(array)->Value(index);

        case arrow::Type::INT8:
            return (int64)std::static_pointer_cast<arrow::Int8Array>(array)->Value(index);
        case arrow::Type::INT16:
            return (int64)std::static_pointer_cast<arrow::Int16Array>(array)->Value(index);
        case arrow::Type::INT32:
            return (int64)std::static_pointer_cast<arrow::Int32Array>(array)->Value(index);
        case arrow::Type::INT64:
            return getIntValue(std::static_pointer_cast<arrow::Int64Array>(array)->Value(index), budget, xsink);

        case arrow::Type::UINT8:
            return (int64)std::static_pointer_cast<arrow::UInt8Array>(array)->Value(index);
        case arrow::Type::UINT16:
            return (int64)std::static_pointer_cast<arrow::UInt16Array>(array)->Value(index);
        case arrow::Type::UINT32:
            return (int64)std::static_pointer_cast<arrow::UInt32Array>(array)->Value(index);
        case arrow::Type::UINT64: {
            uint64_t v = std::static_pointer_cast<arrow::UInt64Array>(array)->Value(index);
            if (v > (uint64_t)std::numeric_limits<int64_t>::max()) {
                if (!budget.take(1, QoreArrowBudget::number_size, xsink)) {
                    return QoreValue();
                }
                return new QoreNumberNode(std::to_string(v).c_str());
            }
            return getIntValue(static_cast<int64_t>(v), budget, xsink);
        }

        case arrow::Type::HALF_FLOAT: {
            // half-float: convert raw uint16_t IEEE 754 bits to double via Float16
            uint16_t raw = std::static_pointer_cast<arrow::HalfFloatArray>(array)->Value(index);
            return (double)arrow::util::Float16::FromBits(raw).ToFloat();
        }
        case arrow::Type::FLOAT:
            return (double)std::static_pointer_cast<arrow::FloatArray>(array)->Value(index);
        case arrow::Type::DOUBLE:
            return std::static_pointer_cast<arrow::DoubleArray>(array)->Value(index);

        case arrow::Type::STRING: {
            auto str_array = std::static_pointer_cast<arrow::StringArray>(array);
            auto val = str_array->GetView(index);
            if (!budget.take(1, val.size(), xsink)) {
                return QoreValue();
            }
            return new QoreStringNode(val.data(), val.size(), QCS_UTF8);
        }
        case arrow::Type::LARGE_STRING: {
            auto str_array = std::static_pointer_cast<arrow::LargeStringArray>(array);
            auto val = str_array->GetView(index);
            if (!budget.take(1, val.size(), xsink)) {
                return QoreValue();
            }
            return new QoreStringNode(val.data(), val.size(), QCS_UTF8);
        }

        case arrow::Type::BINARY: {
            auto bin_array = std::static_pointer_cast<arrow::BinaryArray>(array);
            auto val = bin_array->GetView(index);
            if (!budget.take(1, val.size(), xsink)) {
                return QoreValue();
            }
            SimpleRefHolder<BinaryNode> bin(new BinaryNode);
            bin->append(val.data(), val.size());
            return bin.release();
        }
        case arrow::Type::LARGE_BINARY: {
            auto bin_array = std::static_pointer_cast<arrow::LargeBinaryArray>(array);
            auto val = bin_array->GetView(index);
            if (!budget.take(1, val.size(), xsink)) {
                return QoreValue();
            }
            SimpleRefHolder<BinaryNode> bin(new BinaryNode);
            bin->append(val.data(), val.size());
            return bin.release();
        }
        case arrow::Type::FIXED_SIZE_BINARY: {
            auto bin_array = std::static_pointer_cast<arrow::FixedSizeBinaryArray>(array);
            auto val = bin_array->GetView(index);
            if (!budget.take(1, val.size(), xsink)) {
                return QoreValue();
            }
            SimpleRefHolder<BinaryNode> bin(new BinaryNode);
            bin->append(val.data(), val.size());
            return bin.release();
        }

        case arrow::Type::DATE32: {
            // days since Unix epoch
            auto date_array = std::static_pointer_cast<arrow::Date32Array>(array);
            int32_t days = date_array->Value(index);
            int64_t epoch_secs = static_cast<int64_t>(days) * 86400;
            return DateTimeNode::makeAbsolute(currentTZ(), epoch_secs, 0);
        }
        case arrow::Type::DATE64: {
            // milliseconds since Unix epoch
            auto date_array = std::static_pointer_cast<arrow::Date64Array>(array);
            int64_t ms = date_array->Value(index);
            return DateTimeNode::makeAbsolute(currentTZ(), ms / 1000, (ms % 1000) * 1000);
        }

        case arrow::Type::TIMESTAMP: {
            auto ts_array = std::static_pointer_cast<arrow::TimestampArray>(array);
            auto ts_type = std::static_pointer_cast<arrow::TimestampType>(array->type());
            int64_t val = ts_array->Value(index);

            const AbstractQoreZoneInfo* zone = currentTZ();
            if (!ts_type->timezone().empty()) {
                zone = find_create_timezone(ts_type->timezone().c_str(), xsink);
                if (*xsink) {
                    return QoreValue();
                }
            }

            int64_t secs = 0;
            int us = 0;
            switch (ts_type->unit()) {
                case arrow::TimeUnit::SECOND:
                    secs = val;
                    us = 0;
                    break;
                case arrow::TimeUnit::MILLI:
                    secs = val / 1000;
                    us = (val % 1000) * 1000;
                    break;
                case arrow::TimeUnit::MICRO:
                    secs = val / 1000000;
                    us = val % 1000000;
                    break;
                case arrow::TimeUnit::NANO:
                    secs = val / 1000000000;
                    us = (val % 1000000000) / 1000;
                    break;
            }
            return DateTimeNode::makeAbsolute(zone, secs, us);
        }

        case arrow::Type::TIME32: {
            auto time_array = std::static_pointer_cast<arrow::Time32Array>(array);
            auto time_type = std::static_pointer_cast<arrow::Time32Type>(array->type());
            int32_t val = time_array->Value(index);

            int64_t secs;
            int us = 0;
            if (time_type->unit() == arrow::TimeUnit::SECOND) {
                secs = val;
            } else {
                // MILLI
                secs = val / 1000;
                us = (val % 1000) * 1000;
            }
            // time-of-day as absolute date on epoch day
            return DateTimeNode::makeAbsolute(currentTZ(), secs, us);
        }

        case arrow::Type::TIME64: {
            auto time_array = std::static_pointer_cast<arrow::Time64Array>(array);
            auto time_type = std::static_pointer_cast<arrow::Time64Type>(array->type());
            int64_t val = time_array->Value(index);

            int64_t secs;
            int us;
            if (time_type->unit() == arrow::TimeUnit::MICRO) {
                secs = val / 1000000;
                us = val % 1000000;
            } else {
                // NANO
                secs = val / 1000000000;
                us = (val % 1000000000) / 1000;
            }
            return DateTimeNode::makeAbsolute(currentTZ(), secs, us);
        }

        case arrow::Type::DURATION: {
            auto dur_array = std::static_pointer_cast<arrow::DurationArray>(array);
            auto dur_type = std::static_pointer_cast<arrow::DurationType>(array->type());
            int64_t val = dur_array->Value(index);

            int64_t secs = 0;
            int us = 0;
            switch (dur_type->unit()) {
                case arrow::TimeUnit::SECOND:
                    secs = val;
                    us = 0;
                    break;
                case arrow::TimeUnit::MILLI:
                    secs = val / 1000;
                    us = (val % 1000) * 1000;
                    break;
                case arrow::TimeUnit::MICRO:
                    secs = val / 1000000;
                    us = val % 1000000;
                    break;
                case arrow::TimeUnit::NANO:
                    secs = val / 1000000000;
                    us = (val % 1000000000) / 1000;
                    break;
            }
            return DateTimeNode::makeRelativeFromSeconds(secs, us, xsink);
        }

        case arrow::Type::DECIMAL128: {
            auto dec_array = std::static_pointer_cast<arrow::Decimal128Array>(array);
            auto dec_type = std::static_pointer_cast<arrow::Decimal128Type>(array->type());
            arrow::Decimal128 dec_val(dec_array->GetValue(index));
            std::string str = dec_val.ToString(dec_type->scale());
            return new QoreNumberNode(str.c_str());
        }
        case arrow::Type::DECIMAL256: {
            auto dec_array = std::static_pointer_cast<arrow::Decimal256Array>(array);
            auto dec_type = std::static_pointer_cast<arrow::Decimal256Type>(array->type());
            arrow::Decimal256 dec_val(dec_array->GetValue(index));
            std::string str = dec_val.ToString(dec_type->scale());
            return new QoreNumberNode(str.c_str());
        }

        case arrow::Type::NA:
            return QoreValue();

        case arrow::Type::STRUCT: {
            auto struct_array = std::static_pointer_cast<arrow::StructArray>(array);
            auto struct_type = struct_array->type();
            ReferenceHolder<QoreHashNode> hash(new QoreHashNode(autoTypeInfo), xsink);

            for (int i = 0; i < struct_type->num_fields(); ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "converting Arrow struct value")) {
                    return QoreValue();
                }
                const auto& field = struct_type->field(i);
                if (!budget.take(1, static_cast<int64_t>(field->name().size()) + QoreArrowBudget::member_size
                        + QoreArrowBudget::getValueSize(*field->type()), xsink)) {
                    return QoreValue();
                }
                auto child = struct_array->field(i);
                QoreValue child_val = scalarToQore(child, index, budget, xsink);
                if (*xsink) {
                    return QoreValue();
                }
                hash->setKeyValue(field->name(), child_val, xsink);
            }
            return hash.release();
        }

        case arrow::Type::LIST: {
            auto list_array = std::static_pointer_cast<arrow::ListArray>(array);
            auto values = list_array->values();
            int64_t start = list_array->value_offset(index);
            int64_t length = list_array->value_length(index);

            if (!budget.take(length, QoreArrowBudget::getValueSize(*values->type()), xsink)) {
                return QoreValue();
            }
            ReferenceHolder<QoreListNode> list(new QoreListNode(autoTypeInfo), xsink);
            for (int64_t i = 0; i < length; ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "converting Arrow list value")) {
                    return QoreValue();
                }
                QoreValue elem = scalarToQore(values, start + i, budget, xsink);
                if (*xsink) {
                    return QoreValue();
                }
                list->push(elem, xsink);
            }
            return list.release();
        }
        case arrow::Type::LARGE_LIST: {
            auto list_array = std::static_pointer_cast<arrow::LargeListArray>(array);
            auto values = list_array->values();
            int64_t start = list_array->value_offset(index);
            int64_t length = list_array->value_length(index);

            if (!budget.take(length, QoreArrowBudget::getValueSize(*values->type()), xsink)) {
                return QoreValue();
            }
            ReferenceHolder<QoreListNode> list(new QoreListNode(autoTypeInfo), xsink);
            for (int64_t i = 0; i < length; ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "converting Arrow large_list value")) {
                    return QoreValue();
                }
                QoreValue elem = scalarToQore(values, start + i, budget, xsink);
                if (*xsink) {
                    return QoreValue();
                }
                list->push(elem, xsink);
            }
            return list.release();
        }
        case arrow::Type::FIXED_SIZE_LIST: {
            auto list_array = std::static_pointer_cast<arrow::FixedSizeListArray>(array);
            auto values = list_array->values();
            int64_t start = list_array->value_offset(index);
            int64_t length = list_array->value_length(index);

            if (!budget.take(length, QoreArrowBudget::getValueSize(*values->type()), xsink)) {
                return QoreValue();
            }
            ReferenceHolder<QoreListNode> list(new QoreListNode(autoTypeInfo), xsink);
            for (int64_t i = 0; i < length; ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "converting Arrow fixed_size_list value")) {
                    return QoreValue();
                }
                QoreValue elem = scalarToQore(values, start + i, budget, xsink);
                if (*xsink) {
                    return QoreValue();
                }
                list->push(elem, xsink);
            }
            return list.release();
        }

        case arrow::Type::MAP: {
            auto map_array = std::static_pointer_cast<arrow::MapArray>(array);
            auto keys = map_array->keys();
            auto items = map_array->items();
            int64_t start = map_array->value_offset(index);
            int64_t length = map_array->value_length(index);

            // the size of each key is taken when the key is converted
            if (!budget.take(length, QoreArrowBudget::member_size + QoreArrowBudget::getValueSize(*items->type()),
                    xsink)) {
                return QoreValue();
            }
            ReferenceHolder<QoreHashNode> hash(new QoreHashNode(autoTypeInfo), xsink);
            for (int64_t i = 0; i < length; ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "converting Arrow map value")) {
                    return QoreValue();
                }
                // keys must be strings for Qore hash conversion
                ValueHolder key_val(scalarToQore(keys, start + i, budget, xsink), xsink);
                if (*xsink) {
                    return QoreValue();
                }
                QoreStringValueHelper key_str(*key_val);
                QoreValue item_val = scalarToQore(items, start + i, budget, xsink);
                if (*xsink) {
                    return QoreValue();
                }
                hash->setKeyValue(key_str->c_str(), item_val, xsink);
            }
            return hash.release();
        }

        case arrow::Type::DICTIONARY: {
            auto dict_array = std::static_pointer_cast<arrow::DictionaryArray>(array);
            auto indices = dict_array->indices();
            auto dictionary = dict_array->dictionary();

            // Resolve the dictionary index to the actual value
            auto idx_val = scalarToQore(indices, index, budget, xsink);
            if (*xsink || idx_val.isNothing()) {
                return QoreValue();
            }
            int64_t dict_index = idx_val.getAsBigInt();
            if (dict_index < 0 || dict_index >= dictionary->length()) {
                xsink->raiseException("ARROW-TYPE-ERROR",
                    "dictionary index %lld out of range (0..%lld)",
                    (long long)dict_index, (long long)(dictionary->length() - 1));
                return QoreValue();
            }
            return scalarToQore(dictionary, dict_index, budget, xsink);
        }

        case arrow::Type::DENSE_UNION: {
            auto union_array = std::static_pointer_cast<arrow::DenseUnionArray>(array);
            int child_id = union_array->child_id(index);
            auto child = union_array->field(child_id);
            int64_t offset = union_array->value_offset(index);
            if (!takeUnionValue(*child, budget, xsink)) {
                return QoreValue();
            }
            return scalarToQore(child, offset, budget, xsink);
        }
        case arrow::Type::SPARSE_UNION: {
            auto union_array = std::static_pointer_cast<arrow::SparseUnionArray>(array);
            int child_id = union_array->child_id(index);
            auto child = union_array->field(child_id);
            if (!takeUnionValue(*child, budget, xsink)) {
                return QoreValue();
            }
            return scalarToQore(child, index, budget, xsink);
        }

        default:
            xsink->raiseException("ARROW-TYPE-ERROR",
                "unsupported Arrow type: %s", array->type()->ToString().c_str());
            return QoreValue();
    }
}

QoreListNode* QoreArrowHelper::arrayToList(const std::shared_ptr<arrow::Array>& array, QoreArrowBudget& budget,
        ExceptionSink* xsink) {
    if (!budget.take(1, QoreArrowBudget::node_size, xsink)
            || !budget.take(array->length(), QoreArrowBudget::getValueSize(*array->type()), xsink)) {
        return nullptr;
    }
    ReferenceHolder<QoreListNode> list(new QoreListNode(autoTypeInfo), xsink);

    for (int64_t i = 0; i < array->length(); ++i) {
        if (!(i & 0xff) && i > 0 && qore_check_cancel(xsink)) {
            return nullptr;
        }
        QoreValue val = scalarToQore(array, i, budget, xsink);
        if (*xsink) {
            return nullptr;
        }
        list->push(val, xsink);
    }

    return list.release();
}

//! Gets the node of a value for a column whose Arrow type takes values of only one Qore type
/** A value of type bool, int, float or char gives no node and is stored as null.

    @return true if OK, false if an exception was raised as the value has another type
*/
template<typename T>
static bool getColumnNode(QoreCheckedValueHolder& holder, const QoreValue val, const char* column, size_t row,
        const T*& node) {
    switch (val.getType()) {
        case NT_BOOLEAN:
        case NT_INT:
        case NT_FLOAT:
        case NT_CHAR:
            node = nullptr;
            return true;
        default:
            break;
    }
    node = holder.resolve<const T>(val, "ARROW-TYPE-ERROR", "a value in row %zu of column '%s'", row, column);
    return node != nullptr;
}

bool QoreArrowHelper::appendToBuilder(arrow::ArrayBuilder* builder,
        const std::shared_ptr<arrow::DataType>& type, QoreValue val, const char* column, size_t row,
        int64_t& null_bytes, ExceptionSink* xsink) {
    if (val.isNothing() || val.isNull()) {
        return appendNull(builder, *type, column, row, null_bytes, xsink);
    }

    // this function calls itself for the values of nested types
    if (type->num_fields() && q_check_stack(xsink)) {
        return false;
    }

    // holds the node of a value that must have a certain Qore type
    QoreCheckedValueHolder holder(xsink);
    arrow::Status status;

    switch (type->id()) {
        case arrow::Type::BOOL:
            status = static_cast<arrow::BooleanBuilder*>(builder)->Append(val.getAsBool());
            break;

        case arrow::Type::INT8:
            status = static_cast<arrow::Int8Builder*>(builder)->Append(
                (int8_t)val.getAsBigInt());
            break;
        case arrow::Type::INT16:
            status = static_cast<arrow::Int16Builder*>(builder)->Append(
                (int16_t)val.getAsBigInt());
            break;
        case arrow::Type::INT32:
            status = static_cast<arrow::Int32Builder*>(builder)->Append(
                (int32_t)val.getAsBigInt());
            break;
        case arrow::Type::INT64:
            status = static_cast<arrow::Int64Builder*>(builder)->Append(
                val.getAsBigInt());
            break;

        case arrow::Type::UINT8:
            status = static_cast<arrow::UInt8Builder*>(builder)->Append(
                (uint8_t)val.getAsBigInt());
            break;
        case arrow::Type::UINT16:
            status = static_cast<arrow::UInt16Builder*>(builder)->Append(
                (uint16_t)val.getAsBigInt());
            break;
        case arrow::Type::UINT32:
            status = static_cast<arrow::UInt32Builder*>(builder)->Append(
                (uint32_t)val.getAsBigInt());
            break;
        case arrow::Type::UINT64: {
            // Handle number type for values above INT64_MAX
            uint64_t uv;
            if (val.getType() == NT_NUMBER) {
                QoreStringValueHelper str(val);
                uv = strtoull(str->c_str(), nullptr, 10);
            } else {
                uv = (uint64_t)val.getAsBigInt();
            }
            status = static_cast<arrow::UInt64Builder*>(builder)->Append(uv);
            break;
        }

        case arrow::Type::HALF_FLOAT:
            status = static_cast<arrow::HalfFloatBuilder*>(builder)->Append(
                arrow::util::Float16::FromFloat((float)val.getAsFloat()).bits());
            break;
        case arrow::Type::FLOAT:
            status = static_cast<arrow::FloatBuilder*>(builder)->Append(
                (float)val.getAsFloat());
            break;
        case arrow::Type::DOUBLE:
            status = static_cast<arrow::DoubleBuilder*>(builder)->Append(
                val.getAsFloat());
            break;

        case arrow::Type::STRING: {
            QoreStringValueHelper str(val, QCS_UTF8, xsink);
            if (*xsink) {
                return false;
            }
            status = static_cast<arrow::StringBuilder*>(builder)->Append(
                str->c_str(), str->size());
            break;
        }
        case arrow::Type::LARGE_STRING: {
            QoreStringValueHelper str(val, QCS_UTF8, xsink);
            if (*xsink) {
                return false;
            }
            status = static_cast<arrow::LargeStringBuilder*>(builder)->Append(
                str->c_str(), str->size());
            break;
        }

        case arrow::Type::BINARY: {
            const BinaryNode* bin;
            if (!getColumnNode(holder, val, column, row, bin)) {
                return false;
            }
            if (bin) {
                status = static_cast<arrow::BinaryBuilder*>(builder)->Append(
                    static_cast<const uint8_t*>(bin->getPtr()), bin->size());
            } else {
                return appendNull(builder, *type, column, row, null_bytes, xsink);
            }
            break;
        }
        case arrow::Type::LARGE_BINARY: {
            const BinaryNode* bin;
            if (!getColumnNode(holder, val, column, row, bin)) {
                return false;
            }
            if (bin) {
                status = static_cast<arrow::LargeBinaryBuilder*>(builder)->Append(
                    static_cast<const uint8_t*>(bin->getPtr()), bin->size());
            } else {
                return appendNull(builder, *type, column, row, null_bytes, xsink);
            }
            break;
        }
        case arrow::Type::FIXED_SIZE_BINARY: {
            const BinaryNode* bin;
            if (!getColumnNode(holder, val, column, row, bin)) {
                return false;
            }
            if (bin) {
                auto fsb_type = std::static_pointer_cast<arrow::FixedSizeBinaryType>(type);
                if (bin->size() != static_cast<size_t>(fsb_type->byte_width())) {
                    xsink->raiseException("ARROW-TYPE-ERROR",
                        "fixed_size_binary expects %d bytes, got %d",
                        fsb_type->byte_width(), (int)bin->size());
                    return false;
                }
                status = static_cast<arrow::FixedSizeBinaryBuilder*>(builder)->Append(
                    static_cast<const uint8_t*>(bin->getPtr()));
            } else {
                return appendNull(builder, *type, column, row, null_bytes, xsink);
            }
            break;
        }

        case arrow::Type::DATE32: {
            const DateTimeNode* dt;
            if (!getColumnNode(holder, val, column, row, dt)) {
                return false;
            }
            if (dt) {
                if (dt->isRelative()) {
                    return raiseRelativeDate(*type, column, row, xsink);
                }
                int64_t epoch_days = getEpochDays(*dt);
                if (epoch_days < std::numeric_limits<int32_t>::min()
                        || epoch_days > std::numeric_limits<int32_t>::max()) {
                    return raiseDateRange(*type, column, row, xsink);
                }
                status = static_cast<arrow::Date32Builder*>(builder)->Append(static_cast<int32_t>(epoch_days));
            } else {
                return appendNull(builder, *type, column, row, null_bytes, xsink);
            }
            break;
        }
        case arrow::Type::DATE64: {
            const DateTimeNode* dt;
            if (!getColumnNode(holder, val, column, row, dt)) {
                return false;
            }
            if (dt) {
                if (dt->isRelative()) {
                    return raiseRelativeDate(*type, column, row, xsink);
                }
                int64_t epoch_days = getEpochDays(*dt);
                int64_t ms;
                if (__builtin_mul_overflow(epoch_days, static_cast<int64_t>(86400000), &ms)) {
                    return raiseDateRange(*type, column, row, xsink);
                }
                status = static_cast<arrow::Date64Builder*>(builder)->Append(ms);
            } else {
                return appendNull(builder, *type, column, row, null_bytes, xsink);
            }
            break;
        }

        case arrow::Type::TIMESTAMP: {
            const DateTimeNode* dt;
            if (!getColumnNode(holder, val, column, row, dt)) {
                return false;
            }
            if (dt) {
                auto ts_type = std::static_pointer_cast<arrow::TimestampType>(type);
                int64_t ts_val;
                if (dt->isRelative()) {
                    return raiseRelativeDate(*type, column, row, xsink);
                }
                if (!getEpochValue(*dt, ts_type->unit(), ts_val)) {
                    return raiseDateRange(*type, column, row, xsink);
                }
                status = static_cast<arrow::TimestampBuilder*>(builder)->Append(ts_val);
            } else {
                return appendNull(builder, *type, column, row, null_bytes, xsink);
            }
            break;
        }

        case arrow::Type::TIME32: {
            const DateTimeNode* dt;
            if (!getColumnNode(holder, val, column, row, dt)) {
                return false;
            }
            if (dt) {
                auto time_type = std::static_pointer_cast<arrow::Time32Type>(type);
                // extract time-of-day
                qore_tm info;
                dt->getInfo(info);
                int64_t secs_of_day;
                if (!getSecondsOfDay(info, column, row, secs_of_day, xsink)) {
                    return false;
                }
                int32_t tv;
                if (time_type->unit() == arrow::TimeUnit::SECOND) {
                    tv = static_cast<int32_t>(secs_of_day);
                } else {
                    tv = static_cast<int32_t>(secs_of_day * 1000 + info.us / 1000);
                }
                status = static_cast<arrow::Time32Builder*>(builder)->Append(tv);
            } else {
                return appendNull(builder, *type, column, row, null_bytes, xsink);
            }
            break;
        }
        case arrow::Type::TIME64: {
            const DateTimeNode* dt;
            if (!getColumnNode(holder, val, column, row, dt)) {
                return false;
            }
            if (dt) {
                auto time_type = std::static_pointer_cast<arrow::Time64Type>(type);
                qore_tm info;
                dt->getInfo(info);
                int64_t secs_of_day;
                if (!getSecondsOfDay(info, column, row, secs_of_day, xsink)) {
                    return false;
                }
                int64_t tv;
                if (time_type->unit() == arrow::TimeUnit::MICRO) {
                    tv = secs_of_day * 1000000 + info.us;
                } else {
                    tv = secs_of_day * 1000000000 + (int64_t)info.us * 1000;
                }
                status = static_cast<arrow::Time64Builder*>(builder)->Append(tv);
            } else {
                return appendNull(builder, *type, column, row, null_bytes, xsink);
            }
            break;
        }

        case arrow::Type::DURATION: {
            const DateTimeNode* dt;
            if (!getColumnNode(holder, val, column, row, dt)) {
                return false;
            }
            if (dt) {
                auto dur_type = std::static_pointer_cast<arrow::DurationType>(type);
                int64_t dv;
                if (!dt->isRelative()) {
                    return raiseAbsoluteDate(*type, column, row, xsink);
                }
                if (!getDurationValue(*dt, dur_type->unit(), dv)) {
                    return raiseDateRange(*type, column, row, xsink);
                }
                status = static_cast<arrow::DurationBuilder*>(builder)->Append(dv);
            } else {
                return appendNull(builder, *type, column, row, null_bytes, xsink);
            }
            break;
        }

        case arrow::Type::DECIMAL128: {
            arrow::Decimal128 dec_val;
            if (!getDecimalValue(val, "decimal128", *type, dec_val, xsink)) {
                return false;
            }
            status = static_cast<arrow::Decimal128Builder*>(builder)->Append(dec_val);
            break;
        }
        case arrow::Type::DECIMAL256: {
            arrow::Decimal256 dec_val;
            if (!getDecimalValue(val, "decimal256", *type, dec_val, xsink)) {
                return false;
            }
            status = static_cast<arrow::Decimal256Builder*>(builder)->Append(dec_val);
            break;
        }

        case arrow::Type::NA:
            status = builder->AppendNull();
            break;

        case arrow::Type::STRUCT: {
            auto struct_builder = static_cast<arrow::StructBuilder*>(builder);
            auto struct_type = std::static_pointer_cast<arrow::StructType>(type);
            const QoreHashNode* hash = holder.resolve<const QoreHashNode>(val, "ARROW-TYPE-ERROR",
                "a value in row %zu of column '%s'", row, column);
            if (!hash) {
                return false;
            }
            status = struct_builder->Append();
            if (!status.ok()) {
                xsink->raiseException("ARROW-BUILD-ERROR",
                    "failed to append struct: %s", status.ToString().c_str());
                return false;
            }
            for (int i = 0; i < struct_type->num_fields(); ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "building Arrow struct value")) {
                    return false;
                }
                auto child_field = struct_type->field(i);
                QoreValue child_val = hash->getKeyValue(child_field->name().c_str());
                if (!appendToBuilder(struct_builder->child_builder(i).get(),
                        child_field->type(), child_val, column, row, null_bytes, xsink)) {
                    return false;
                }
            }
            return true;
        }

        case arrow::Type::LIST: {
            auto list_builder = static_cast<arrow::ListBuilder*>(builder);
            auto list_type = std::static_pointer_cast<arrow::ListType>(type);
            const QoreListNode* qlist = holder.resolve<const QoreListNode>(val, "ARROW-TYPE-ERROR",
                "a value in row %zu of column '%s'", row, column);
            if (!qlist) {
                return false;
            }
            status = list_builder->Append();
            if (!status.ok()) {
                xsink->raiseException("ARROW-BUILD-ERROR",
                    "failed to append list: %s", status.ToString().c_str());
                return false;
            }
            auto value_builder = list_builder->value_builder();
            for (size_t i = 0; i < qlist->size(); ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "building Arrow list value")) {
                    return false;
                }
                if (!appendToBuilder(value_builder, list_type->value_type(),
                        qlist->retrieveEntry(i), column, row, null_bytes, xsink)) {
                    return false;
                }
            }
            return true;
        }

        case arrow::Type::LARGE_LIST: {
            auto list_builder = static_cast<arrow::LargeListBuilder*>(builder);
            auto list_type = std::static_pointer_cast<arrow::LargeListType>(type);
            const QoreListNode* qlist = holder.resolve<const QoreListNode>(val, "ARROW-TYPE-ERROR",
                "a value in row %zu of column '%s'", row, column);
            if (!qlist) {
                return false;
            }
            status = list_builder->Append();
            if (!status.ok()) {
                xsink->raiseException("ARROW-BUILD-ERROR",
                    "failed to append large_list: %s", status.ToString().c_str());
                return false;
            }
            auto value_builder = list_builder->value_builder();
            for (size_t i = 0; i < qlist->size(); ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "building Arrow large_list value")) {
                    return false;
                }
                if (!appendToBuilder(value_builder, list_type->value_type(),
                        qlist->retrieveEntry(i), column, row, null_bytes, xsink)) {
                    return false;
                }
            }
            return true;
        }

        case arrow::Type::FIXED_SIZE_LIST: {
            auto list_builder = static_cast<arrow::FixedSizeListBuilder*>(builder);
            auto list_type = std::static_pointer_cast<arrow::FixedSizeListType>(type);
            const QoreListNode* qlist = holder.resolve<const QoreListNode>(val, "ARROW-TYPE-ERROR",
                "a value in row %zu of column '%s'", row, column);
            if (!qlist) {
                return false;
            }
            if (qlist->size() != static_cast<size_t>(list_type->list_size())) {
                xsink->raiseException("ARROW-TYPE-ERROR",
                    "fixed_size_list expects %d elements, got %d",
                    list_type->list_size(), static_cast<int>(qlist->size()));
                return false;
            }
            status = list_builder->Append();
            if (!status.ok()) {
                xsink->raiseException("ARROW-BUILD-ERROR",
                    "failed to append fixed_size_list: %s", status.ToString().c_str());
                return false;
            }
            auto value_builder = list_builder->value_builder();
            for (size_t i = 0; i < qlist->size(); ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "building Arrow fixed_size_list value")) {
                    return false;
                }
                if (!appendToBuilder(value_builder, list_type->value_type(),
                        qlist->retrieveEntry(i), column, row, null_bytes, xsink)) {
                    return false;
                }
            }
            return true;
        }

        case arrow::Type::MAP: {
            auto map_builder = static_cast<arrow::MapBuilder*>(builder);
            auto map_type = std::static_pointer_cast<arrow::MapType>(type);
            const QoreHashNode* hash = holder.resolve<const QoreHashNode>(val, "ARROW-TYPE-ERROR",
                "a value in row %zu of column '%s'", row, column);
            if (!hash) {
                return false;
            }
            status = map_builder->Append();
            if (!status.ok()) {
                xsink->raiseException("ARROW-BUILD-ERROR",
                    "failed to append map: %s", status.ToString().c_str());
                return false;
            }
            auto key_builder = map_builder->key_builder();
            auto item_builder = map_builder->item_builder();
            ConstHashIterator hi(hash);
            size_t map_index = 0;
            while (hi.next()) {
                if (map_index && !(map_index % 100) && qore_check_cancel(xsink, "building Arrow map value")) {
                    return false;
                }
                // Map keys are always strings from Qore hash keys
                SimpleRefHolder<QoreStringNode> key_str(new QoreStringNode(hi.getKey()));
                QoreValue key_qv(*key_str);
                if (!appendToBuilder(key_builder, map_type->key_type(), key_qv, column, row, null_bytes, xsink)) {
                    return false;
                }
                if (!appendToBuilder(item_builder, map_type->item_type(), hi.get(), column, row, null_bytes, xsink)) {
                    return false;
                }
                ++map_index;
            }
            return true;
        }

        default:
            xsink->raiseException("ARROW-TYPE-ERROR",
                "unsupported Arrow type for building: %s", type->ToString().c_str());
            return false;
    }

    if (!status.ok()) {
        xsink->raiseException("ARROW-BUILD-ERROR",
            "failed to append value: %s", status.ToString().c_str());
        return false;
    }
    return true;
}

std::shared_ptr<arrow::Array> QoreArrowHelper::listToArray(
        const std::shared_ptr<arrow::DataType>& type,
        const QoreListNode* list, const char* column, ExceptionSink* xsink) {
    auto result = arrow::MakeBuilder(type, arrow::default_memory_pool());
    if (!result.ok()) {
        xsink->raiseException("ARROW-BUILD-ERROR",
            "failed to create builder for type %s: %s",
            type->ToString().c_str(), result.status().ToString().c_str());
        return nullptr;
    }
    auto builder = std::move(result).ValueUnsafe();

    // Pre-allocate capacity to avoid repeated reallocations
    auto reserve_status = builder->Reserve(list->size());
    if (!reserve_status.ok()) {
        xsink->raiseException("ARROW-BUILD-ERROR",
            "failed to reserve capacity for %d elements: %s",
            (int)list->size(), reserve_status.ToString().c_str());
        return nullptr;
    }

    int64_t null_bytes = 0;
    for (size_t i = 0; i < list->size(); ++i) {
        if (!(i & 0xff) && i > 0 && qore_check_cancel(xsink)) {
            return nullptr;
        }
        if (!appendToBuilder(builder.get(), type, list->retrieveEntry(i), column, i, null_bytes, xsink)) {
            return nullptr;
        }
    }

    auto finish_result = builder->Finish();
    if (!finish_result.ok()) {
        xsink->raiseException("ARROW-BUILD-ERROR",
            "failed to finish building array: %s", finish_result.status().ToString().c_str());
        return nullptr;
    }
    return std::move(finish_result).ValueUnsafe();
}

#ifdef QORE_GRPC_HAVE_COLUMNAR_RESULT_V2
std::shared_ptr<arrow::RecordBatch> QoreArrowHelper::columnarResultToRecordBatch(
        const QoreColumnarResult* result, ExceptionSink* xsink) {
    if (!result) {
        xsink->raiseException("ARROW-COLUMNAR-ERROR", "missing ColumnarResult value");
        return nullptr;
    }

#ifdef QORE_GRPC_HAVE_ARROW_C_DATA_INTEROP
    bool cdata_supported = columnarResultSupportsQoreCDataExport(result, xsink);
    if (*xsink) {
        return nullptr;
    }
    if (cdata_supported) {
        ArrowSchema schema = {};
        ArrowArray array = {};
        if (qore_columnar_result_export_arrow_c_data(result, &schema, &array, xsink)) {
            qore_arrow_schema_release(&schema);
            qore_arrow_array_release(&array);
            return nullptr;
        }

        auto imported = arrow::ImportRecordBatch(&array, &schema);
        if (!imported.ok()) {
            qore_arrow_schema_release(&schema);
            qore_arrow_array_release(&array);
            xsink->raiseException("ARROW-COLUMNAR-ERROR",
                "failed to import ColumnarResult Arrow C Data into an Arrow RecordBatch: %s",
                imported.status().ToString().c_str());
            return nullptr;
        }
        return std::move(imported).ValueUnsafe();
    }
#endif

    arrow::FieldVector fields;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    fields.reserve(result->numColumns());
    arrays.reserve(result->numColumns());

    for (size_t i = 0; i < result->numColumns(); ++i) {
        if (i && !(i % 100) && qore_check_cancel(xsink, "converting ColumnarResult to Arrow RecordBatch")) {
            return nullptr;
        }

        const QoreColumnarResult::Column* column = result->getColumn(i);
        assert(column);

        QoreColumnarTypeDescriptor schema = column->schema;
        if (schema.name.empty()) {
            schema.name = column->name;
        }
        if (schema.buffer_type == QoreBufferElementType::Invalid && column->data.getType() == NT_BUFFER) {
            const QoreBufferNode* buffer = column->data.get<const QoreBufferNode>();
            schema.buffer_type = buffer->getElementType();
            schema.nullable = buffer->hasNullableElements();
        }

        auto field = columnarDescriptorToArrowField(schema, column->name, xsink);
        if (!field) {
            return nullptr;
        }

        std::shared_ptr<arrow::Array> array;
        if (column->data.getType() == NT_BUFFER) {
            const QoreBufferNode* buffer = column->data.get<const QoreBufferNode>();
            array = qoreBufferToArrowArray(buffer, field->type(), xsink);
            if (*xsink) {
                return nullptr;
            }
            if (!array) {
                ReferenceHolder<QoreListNode> list(buffer->toList(xsink), xsink);
                if (*xsink) {
                    return nullptr;
                }
                array = listToArray(field->type(), *list, column->name.c_str(), xsink);
            }
        } else if (column->data.getType() == NT_LIST) {
            array = listToArray(field->type(), column->data.get<const QoreListNode>(), column->name.c_str(),
                xsink);
        } else {
            xsink->raiseException("ARROW-COLUMNAR-ERROR",
                "column '%s' has type '%s'; expected list or buffer",
                column->name.c_str(), column->data.getTypeName());
            return nullptr;
        }

        if (!array) {
            return nullptr;
        }
        if (array->length() != static_cast<int64_t>(result->numRows())) {
            xsink->raiseException("ARROW-COLUMNAR-ERROR",
                "column '%s' has %lld rows, expected %lld",
                column->name.c_str(), (long long)array->length(), (long long)result->numRows());
            return nullptr;
        }

        fields.push_back(field);
        arrays.push_back(array);
    }

    return arrow::RecordBatch::Make(arrow::schema(fields), static_cast<int64_t>(result->numRows()), arrays);
}

#ifdef QORE_GRPC_HAVE_ARROW_C_DATA_INTEROP
//! Takes the size of the values that Qore makes when it imports a string, list or struct array
/** The types are those of arrowTypeSupportsQoreCDataImport(); the size is estimated from the lengths of the arrays
    before the import, as for a conversion to a list.
*/
static bool takeImportedValues(const arrow::Array& array, QoreArrowBudget& budget, ExceptionSink* xsink) {
    if (!budget.take(1, QoreArrowBudget::node_size, xsink)
            || !budget.take(array.length(), QoreArrowBudget::getValueSize(*array.type()), xsink)) {
        return false;
    }
    switch (array.type_id()) {
        case arrow::Type::INT64: {
            // the values that do not fit in a QoreValue
            const auto& int_array = static_cast<const arrow::Int64Array&>(array);
            int64_t count = 0;
            for (int64_t i = 0; i < array.length(); ++i) {
                if (!(i & 0xff) && i > 0 && qore_check_cancel(xsink, "checking the size of Arrow integers")) {
                    return false;
                }
                if (!int_array.IsNull(i) && !QoreValue::fitsInline(int_array.Value(i))) {
                    ++count;
                }
            }
            return budget.take(count, QoreArrowBudget::int_node_size, xsink);
        }
        case arrow::Type::STRING:
            return budget.take(1, static_cast<const arrow::StringArray&>(array).total_values_length(), xsink);
        case arrow::Type::LARGE_STRING:
            return budget.take(1, static_cast<const arrow::LargeStringArray&>(array).total_values_length(), xsink);
        case arrow::Type::LIST:
            return takeImportedValues(*static_cast<const arrow::ListArray&>(array).values(), budget, xsink);
        case arrow::Type::LARGE_LIST:
            return takeImportedValues(*static_cast<const arrow::LargeListArray&>(array).values(), budget, xsink);
        case arrow::Type::STRUCT: {
            const auto& struct_array = static_cast<const arrow::StructArray&>(array);
            const int64_t member_count = array.length() ? array.length() : 1;
            for (int i = 0; i < struct_array.num_fields(); ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "checking the size of Arrow struct values")) {
                    return false;
                }
                int64_t name_size = array.type()->field(i)->name().size();
                if (!budget.take(member_count, QoreArrowBudget::member_size + name_size, xsink)
                        || !takeImportedValues(*struct_array.field(i), budget, xsink)) {
                    return false;
                }
            }
            return true;
        }
        default:
            return true;
    }
}
#endif

QoreColumnarResult* QoreArrowHelper::recordBatchToColumnarResult(
        const std::shared_ptr<arrow::RecordBatch>& batch, QoreArrowBudget& budget, ExceptionSink* xsink) {
    if (!batch) {
        xsink->raiseException("ARROW-COLUMNAR-ERROR", "missing Arrow RecordBatch value");
        return nullptr;
    }

#ifdef QORE_GRPC_HAVE_ARROW_C_DATA_INTEROP
    bool cdata_supported = recordBatchSupportsQoreCDataImport(batch, xsink);
    if (*xsink) {
        return nullptr;
    }
    if (cdata_supported) {
        for (int i = 0; i < batch->num_columns(); ++i) {
            if (i && !(i % 100) && qore_check_cancel(xsink, "checking the size of Arrow columns")) {
                return nullptr;
            }
            auto column = batch->column(i);
            switch (column->type_id()) {
                case arrow::Type::STRING:
                case arrow::Type::LARGE_STRING:
                case arrow::Type::LIST:
                case arrow::Type::LARGE_LIST:
                case arrow::Type::STRUCT:
                    if (!takeImportedValues(*column, budget, xsink)) {
                        return nullptr;
                    }
                    break;
                default:
                    // used without copying
                    break;
            }
        }

        ArrowSchema schema = {};
        ArrowArray array = {};
        arrow::Status status = arrow::ExportRecordBatch(*batch, &array, &schema);
        if (!status.ok()) {
            qore_arrow_schema_release(&schema);
            qore_arrow_array_release(&array);
            xsink->raiseException("ARROW-COLUMNAR-ERROR",
                "failed to export Arrow RecordBatch through the Arrow C Data Interface: %s",
                status.ToString().c_str());
            return nullptr;
        }

        QoreColumnarResult* result = qore_columnar_result_import_arrow_c_data(&schema, &array, xsink);
        if (*xsink) {
            qore_arrow_schema_release(&schema);
            qore_arrow_array_release(&array);
            return nullptr;
        }
        return result;
    }
#endif

    ReferenceHolder<QoreColumnarResult> result(new QoreColumnarResult, xsink);
    for (int i = 0; i < batch->num_columns(); ++i) {
        if (i && !(i % 100) && qore_check_cancel(xsink, "converting Arrow RecordBatch to ColumnarResult")) {
            return nullptr;
        }

        auto field = batch->schema()->field(i);
        auto array = batch->column(i);
        QoreColumnarTypeDescriptor schema = arrowFieldToColumnarDescriptor(field, xsink);
        if (*xsink) {
            return nullptr;
        }
        ReferenceHolder<QoreBufferNode> buffer(arrowArrayToDenseBuffer(array, field, xsink), xsink);
        if (*xsink) {
            return nullptr;
        }

        if (buffer) {
            if (result->addColumn(field->name().c_str(), QoreValue(buffer.release()), schema, xsink)) {
                return nullptr;
            }
            continue;
        }

        ReferenceHolder<QoreListNode> list(arrayToList(array, budget, xsink), xsink);
        if (*xsink) {
            return nullptr;
        }
        if (result->addColumn(field->name().c_str(), QoreValue(list.release()), schema, xsink)) {
            return nullptr;
        }
    }

    return result.release();
}
#endif

QoreHashNode* QoreArrowHelper::fieldToHash(const std::shared_ptr<arrow::Field>& field,
        ExceptionSink* xsink) {
    ReferenceHolder<QoreHashNode> hash(new QoreHashNode(hashdeclArrowFieldInfo, xsink), xsink);

    hash->setKeyValue("name", new QoreStringNode(field->name()), xsink);
    if (*xsink) {
        return nullptr;
    }
    hash->setKeyValue("type", new QoreStringNode(typeName(field->type())), xsink);
    if (*xsink) {
        return nullptr;
    }
    hash->setKeyValue("nullable", field->nullable(), xsink);
    if (*xsink) {
        return nullptr;
    }

    // metadata
    if (field->metadata()) {
        hash->setKeyValue("metadata", metadataToHash(field->metadata(), xsink), xsink);
        if (*xsink) {
            return nullptr;
        }
    }

    // children (for nested types)
    auto type = field->type();
    if (type->num_fields() > 0) {
        ReferenceHolder<QoreListNode> children(new QoreListNode(hashdeclArrowFieldInfo->getTypeInfo()), xsink);
        for (int i = 0; i < type->num_fields(); ++i) {
            if (i && !(i % 100) && qore_check_cancel(xsink, "building Arrow field children")) {
                return nullptr;
            }
            QoreHashNode* child_hash = fieldToHash(type->field(i), xsink);
            if (*xsink) {
                return nullptr;
            }
            children->push(child_hash, xsink);
            if (*xsink) {
                return nullptr;
            }
        }
        hash->setKeyValue("children", children.release(), xsink);
        if (*xsink) {
            return nullptr;
        }
    }

    return hash.release();
}

QoreHashNode* QoreArrowHelper::metadataToHash(
        const std::shared_ptr<const arrow::KeyValueMetadata>& metadata,
        ExceptionSink* xsink) {
    if (!metadata) {
        return nullptr;
    }

    ReferenceHolder<QoreHashNode> hash(new QoreHashNode(stringTypeInfo), xsink);
    for (int64_t i = 0; i < metadata->size(); ++i) {
        if (i && !(i % 100) && qore_check_cancel(xsink, "converting Arrow metadata to Qore")) {
            return nullptr;
        }
        hash->setKeyValue(metadata->key(i), new QoreStringNode(metadata->value(i)), xsink);
        if (*xsink) {
            return nullptr;
        }
    }
    return hash.release();
}

std::shared_ptr<arrow::KeyValueMetadata> QoreArrowHelper::hashToMetadata(
        const QoreHashNode* hash, ExceptionSink* xsink) {
    if (!hash) {
        return nullptr;
    }

    auto metadata = std::make_shared<arrow::KeyValueMetadata>();
    ConstHashIterator hi(hash);
    size_t i = 0;
    while (hi.next()) {
        if (i && !(i % 100) && xsink && qore_check_cancel(xsink, "building Arrow metadata")) {
            return nullptr;
        }
        QoreStringValueHelper str(hi.get());
        metadata->Append(hi.getKey(), std::string(str->c_str()));
        ++i;
    }
    return metadata;
}

QoreHashNode* QoreArrowHelper::schemaToHash(const std::shared_ptr<arrow::Schema>& schema,
        ExceptionSink* xsink) {
    ReferenceHolder<QoreHashNode> hash(new QoreHashNode(hashdeclArrowSchemaInfo, xsink), xsink);

    // fields
    ReferenceHolder<QoreListNode> fields(new QoreListNode(hashdeclArrowFieldInfo->getTypeInfo()), xsink);
    for (int i = 0; i < schema->num_fields(); ++i) {
        if (i && !(i % 100) && qore_check_cancel(xsink, "converting Arrow schema to hash")) {
            return nullptr;
        }
        QoreHashNode* field_hash = fieldToHash(schema->field(i), xsink);
        if (*xsink) {
            return nullptr;
        }
        fields->push(field_hash, xsink);
        if (*xsink) {
            return nullptr;
        }
    }
    hash->setKeyValue("fields", fields.release(), xsink);
    if (*xsink) {
        return nullptr;
    }

    // metadata
    if (schema->metadata()) {
        hash->setKeyValue("metadata", metadataToHash(schema->metadata(), xsink), xsink);
        if (*xsink) {
            return nullptr;
        }
    }

    return hash.release();
}

std::shared_ptr<arrow::Field> QoreArrowHelper::childToField(
        const QoreListNode* children, size_t i, const char* name, int depth, ExceptionSink* xsink) {
    QoreCheckedValueHolder holder(xsink);
    const QoreHashNode* child_hash = holder.resolve<const QoreHashNode>(children->retrieveEntry(i),
        "ARROW-SCHEMA-ERROR", "child %zu of field '%s'", i, name);
    return child_hash ? hashToField(child_hash, depth + 1, xsink) : nullptr;
}

std::shared_ptr<arrow::Field> QoreArrowHelper::hashToField(
        const QoreHashNode* field_hash, int depth, ExceptionSink* xsink) {
    // this function calls itself for child fields
    if (q_check_stack(xsink)) {
        return nullptr;
    }
    if (depth > max_field_depth) {
        xsink->raiseException("ARROW-SCHEMA-ERROR", "fields are nested deeper than the maximum of %d levels",
            max_field_depth);
        return nullptr;
    }

    // name (required)
    QoreValue name_val = field_hash->getKeyValue("name");
    if (name_val.isNothing()) {
        xsink->raiseException("ARROW-SCHEMA-ERROR", "field definition missing 'name'");
        return nullptr;
    }
    QoreStringValueHelper name_str(name_val);

    // type (required)
    QoreValue type_val = field_hash->getKeyValue("type");
    if (type_val.isNothing()) {
        xsink->raiseException("ARROW-SCHEMA-ERROR", "field definition missing 'type'");
        return nullptr;
    }
    QoreStringValueHelper type_str(type_val);
    auto data_type = parseTypeName(type_str->c_str(), xsink);
    if (!data_type) {
        return nullptr;
    }

    // nullable (default true)
    bool nullable = true;
    QoreValue nullable_val = field_hash->getKeyValue("nullable");
    if (!nullable_val.isNothing()) {
        nullable = nullable_val.getAsBool();
    }

    // metadata (optional)
    std::shared_ptr<arrow::KeyValueMetadata> metadata;
    QoreCheckedValueHolder meta_holder(xsink);
    const QoreHashNode* meta_hash = meta_holder.resolveOrNothing<const QoreHashNode>(
        field_hash->getKeyValue("metadata"), "ARROW-SCHEMA-ERROR", "'metadata' of field '%s'", name_str->c_str());
    if (*xsink) {
        return nullptr;
    }
    if (meta_hash) {
        metadata = hashToMetadata(meta_hash, xsink);
        if (*xsink) {
            return nullptr;
        }
    }

    // children (for nested types that need them at construction time)
    QoreCheckedValueHolder children_holder(xsink);
    const QoreListNode* children = children_holder.resolveOrNothing<const QoreListNode>(
        field_hash->getKeyValue("children"), "ARROW-SCHEMA-ERROR", "'children' of field '%s'", name_str->c_str());
    if (*xsink) {
        return nullptr;
    }
    if (children && children->size() > 0) {
        // For struct, list, map types - we need to build child fields
        if (data_type->id() == arrow::Type::STRUCT) {
            arrow::FieldVector child_fields;
            for (size_t i = 0; i < children->size(); ++i) {
                if (i && !(i % 100) && qore_check_cancel(xsink, "building Arrow struct fields")) {
                    return nullptr;
                }
                auto child_field = childToField(children, i, name_str->c_str(), depth, xsink);
                if (!child_field) {
                    return nullptr;
                }
                child_fields.push_back(child_field);
            }
            data_type = arrow::struct_(child_fields);
        } else if (data_type->id() == arrow::Type::LIST && children->size() >= 1) {
            auto child_field = childToField(children, 0, name_str->c_str(), depth, xsink);
            if (!child_field) {
                return nullptr;
            }
            data_type = arrow::list(child_field);
        } else if (data_type->id() == arrow::Type::LARGE_LIST && children->size() >= 1) {
            auto child_field = childToField(children, 0, name_str->c_str(), depth, xsink);
            if (!child_field) {
                return nullptr;
            }
            data_type = arrow::large_list(child_field);
        } else if (data_type->id() == arrow::Type::FIXED_SIZE_LIST && children->size() >= 1) {
            auto child_field = childToField(children, 0, name_str->c_str(), depth, xsink);
            if (!child_field) {
                return nullptr;
            }
            auto list_type = std::static_pointer_cast<arrow::FixedSizeListType>(data_type);
            data_type = arrow::fixed_size_list(child_field, list_type->list_size());
        } else if (data_type->id() == arrow::Type::MAP && children->size() >= 2) {
            auto key_field = childToField(children, 0, name_str->c_str(), depth, xsink);
            if (!key_field) {
                return nullptr;
            }
            auto val_field = childToField(children, 1, name_str->c_str(), depth, xsink);
            if (!val_field) {
                return nullptr;
            }
            data_type = arrow::map(key_field->type(), val_field->type());
        }
    }

    return arrow::field(std::string(name_str->c_str()), data_type, nullable,
        metadata);
}

std::shared_ptr<arrow::Schema> QoreArrowHelper::hashToSchema(
        const QoreListNode* fields, const QoreHashNode* metadata, ExceptionSink* xsink) {
    arrow::FieldVector field_vec;

    for (size_t i = 0; i < fields->size(); ++i) {
        if (i && !(i % 100) && qore_check_cancel(xsink, "building Arrow schema from hash")) {
            return nullptr;
        }
        QoreCheckedValueHolder holder(xsink);
        const QoreHashNode* field_hash = holder.resolve<const QoreHashNode>(fields->retrieveEntry(i),
            "ARROW-SCHEMA-ERROR", "field definition %zu", i);
        if (!field_hash) {
            return nullptr;
        }
        auto field = hashToField(field_hash, 1, xsink);
        if (!field) {
            return nullptr;
        }
        field_vec.push_back(field);
    }

    auto arrow_metadata = hashToMetadata(metadata, xsink);
    if (*xsink) {
        return nullptr;
    }
    return arrow::schema(field_vec, arrow_metadata);
}

std::shared_ptr<arrow::DataType> QoreArrowHelper::parseTypeName(const std::string& type_name,
        ExceptionSink* xsink) {
    // Basic types
    if (type_name == "bool") {
        return arrow::boolean();
    }
    if (type_name == "int8") {
        return arrow::int8();
    }
    if (type_name == "int16") {
        return arrow::int16();
    }
    if (type_name == "int32") {
        return arrow::int32();
    }
    if (type_name == "int64") {
        return arrow::int64();
    }
    if (type_name == "uint8") {
        return arrow::uint8();
    }
    if (type_name == "uint16") {
        return arrow::uint16();
    }
    if (type_name == "uint32") {
        return arrow::uint32();
    }
    if (type_name == "uint64") {
        return arrow::uint64();
    }
    if (type_name == "float16" || type_name == "halffloat" || type_name == "half_float") {
        return arrow::float16();
    }
    if (type_name == "float" || type_name == "float32") {
        return arrow::float32();
    }
    if (type_name == "double" || type_name == "float64") {
        return arrow::float64();
    }
    if (type_name == "string" || type_name == "utf8") {
        return arrow::utf8();
    }
    if (type_name == "large_string" || type_name == "large_utf8") {
        return arrow::large_utf8();
    }
    if (type_name == "binary") {
        return arrow::binary();
    }
    if (type_name == "large_binary") {
        return arrow::large_binary();
    }
    if (type_name == "date32" || type_name == "date32[day]") {
        return arrow::date32();
    }
    if (type_name == "date64" || type_name == "date64[ms]") {
        return arrow::date64();
    }
    if (type_name == "null") {
        return arrow::null();
    }

    // the text between the brackets of a type with parameters
    std::string params;
    bool has_params = false;
    int32_t size = 0;
    arrow::TimeUnit::type unit = arrow::TimeUnit::MICRO;

    // Timestamp types: timestamp[s], timestamp[ms], timestamp[us], timestamp[ns],
    // timestamp[us, tz=UTC], etc.
    if (splitTypeName(type_name, "timestamp", "[]", params, has_params, xsink)) {
        if (!has_params) {
            return arrow::timestamp(arrow::TimeUnit::MICRO);
        }
        std::string tz;
        auto comma = params.find(',');
        if (comma != std::string::npos) {
            auto tz_pos = params.find_first_not_of(' ', comma + 1);
            if (tz_pos == std::string::npos || params.compare(tz_pos, 3, "tz=")) {
                xsink->raiseException("ARROW-TYPE-ERROR",
                    "malformed timestamp type: %s", type_name.c_str());
                return nullptr;
            }
            tz = params.substr(tz_pos + 3);
            params.resize(comma);
        }
        return parseTypeUnit(params, type_name, {arrow::TimeUnit::SECOND, arrow::TimeUnit::MILLI,
            arrow::TimeUnit::MICRO, arrow::TimeUnit::NANO}, unit, xsink) ? arrow::timestamp(unit, tz) : nullptr;
    }
    if (*xsink) {
        return nullptr;
    }

    // Time types: time32[s], time32[ms], time64[us], time64[ns]
    if (splitTypeName(type_name, "time32", "[]", params, has_params, xsink)) {
        if (!has_params) {
            return arrow::time32(arrow::TimeUnit::MILLI);
        }
        return parseTypeUnit(params, type_name, {arrow::TimeUnit::SECOND, arrow::TimeUnit::MILLI}, unit, xsink)
            ? arrow::time32(unit) : nullptr;
    }
    if (*xsink) {
        return nullptr;
    }
    if (splitTypeName(type_name, "time64", "[]", params, has_params, xsink)) {
        if (!has_params) {
            return arrow::time64(arrow::TimeUnit::MICRO);
        }
        return parseTypeUnit(params, type_name, {arrow::TimeUnit::MICRO, arrow::TimeUnit::NANO}, unit, xsink)
            ? arrow::time64(unit) : nullptr;
    }
    if (*xsink) {
        return nullptr;
    }

    // Duration types: duration[s], duration[ms], duration[us], duration[ns]
    if (splitTypeName(type_name, "duration", "[]", params, has_params, xsink)) {
        if (!has_params) {
            return arrow::duration(arrow::TimeUnit::MICRO);
        }
        return parseTypeUnit(params, type_name, {arrow::TimeUnit::SECOND, arrow::TimeUnit::MILLI,
            arrow::TimeUnit::MICRO, arrow::TimeUnit::NANO}, unit, xsink) ? arrow::duration(unit) : nullptr;
    }
    if (*xsink) {
        return nullptr;
    }

    // Decimal types: decimal128(38, 10), decimal256(76, 20)
    for (bool wide : {false, true}) {
        const char* base = wide ? "decimal256" : "decimal128";
        if (splitTypeName(type_name, base, "()", params, has_params, xsink)) {
            if (!has_params) {
                return wide ? makeDecimalType(true, 76, 20, xsink) : makeDecimalType(false, 38, 10, xsink);
            }
            auto comma = params.find(',');
            if (comma == std::string::npos) {
                xsink->raiseException("ARROW-TYPE-ERROR",
                    "malformed %s type: %s; expecting a precision and a scale", base, type_name.c_str());
                return nullptr;
            }
            int32_t precision, scale;
            if (!parseTypeInt(params.substr(0, comma), type_name, precision, xsink)
                || !parseTypeInt(params.substr(comma + 1), type_name, scale, xsink)) {
                return nullptr;
            }
            return makeDecimalType(wide, precision, scale, xsink);
        }
        if (*xsink) {
            return nullptr;
        }
    }

    // Fixed-size binary: fixed_size_binary[N]
    if (splitTypeName(type_name, "fixed_size_binary", "[]", params, has_params, xsink)) {
        if (!has_params) {
            xsink->raiseException("ARROW-TYPE-ERROR",
                "fixed_size_binary requires a size: fixed_size_binary[N]");
            return nullptr;
        }
        return parseTypeInt(params, type_name, size, xsink) ? makeFixedSizeBinaryType(size, xsink) : nullptr;
    }
    if (*xsink) {
        return nullptr;
    }

    // Struct type (without children -- children are added later from the children field)
    if (type_name == "struct") {
        return arrow::struct_({});
    }

    // List types
    if (type_name == "list") {
        return arrow::list(arrow::utf8());  // default element type; overridden by children
    }
    if (type_name == "large_list") {
        return arrow::large_list(arrow::utf8());
    }
    if (splitTypeName(type_name, "fixed_size_list", "[]", params, has_params, xsink)) {
        if (!has_params) {
            xsink->raiseException("ARROW-TYPE-ERROR",
                "fixed_size_list requires a size: fixed_size_list[N]");
            return nullptr;
        }
        if (!parseTypeInt(params, type_name, size, xsink)) {
            return nullptr;
        }
        if (size < 0) {
            xsink->raiseException("ARROW-TYPE-ERROR", "invalid fixed_size_list size %d; expecting 0 - %d", size,
                std::numeric_limits<int32_t>::max());
            return nullptr;
        }
        return arrow::fixed_size_list(arrow::field("item", arrow::utf8(), true), size);
    }
    if (*xsink) {
        return nullptr;
    }

    // Map type
    if (type_name == "map") {
        return arrow::map(arrow::utf8(), arrow::utf8());  // default; overridden by children
    }

    xsink->raiseException("ARROW-TYPE-ERROR",
        "unknown Arrow type name: '%s'", type_name.c_str());
    return nullptr;
}

std::string QoreArrowHelper::typeName(const std::shared_ptr<arrow::DataType>& type) {
    switch (type->id()) {
        case arrow::Type::BOOL:
            return "bool";
        case arrow::Type::INT8:
            return "int8";
        case arrow::Type::INT16:
            return "int16";
        case arrow::Type::INT32:
            return "int32";
        case arrow::Type::INT64:
            return "int64";
        case arrow::Type::UINT8:
            return "uint8";
        case arrow::Type::UINT16:
            return "uint16";
        case arrow::Type::UINT32:
            return "uint32";
        case arrow::Type::UINT64:
            return "uint64";
        case arrow::Type::HALF_FLOAT:
            return "float16";
        case arrow::Type::FLOAT:
            return "float32";
        case arrow::Type::DOUBLE:
            return "float64";
        case arrow::Type::STRING:
            return "utf8";
        case arrow::Type::LARGE_STRING:
            return "large_utf8";
        case arrow::Type::BINARY:
            return "binary";
        case arrow::Type::LARGE_BINARY:
            return "large_binary";
        case arrow::Type::DATE32:
            return "date32";
        case arrow::Type::DATE64:
            return "date64";
        case arrow::Type::NA:
            return "null";
        case arrow::Type::TIMESTAMP: {
            auto ts_type = std::static_pointer_cast<arrow::TimestampType>(type);
            std::string unit;
            switch (ts_type->unit()) {
                case arrow::TimeUnit::SECOND:
                    unit = "s";
                    break;
                case arrow::TimeUnit::MILLI:
                    unit = "ms";
                    break;
                case arrow::TimeUnit::MICRO:
                    unit = "us";
                    break;
                case arrow::TimeUnit::NANO:
                    unit = "ns";
                    break;
            }
            if (ts_type->timezone().empty()) {
                return "timestamp[" + unit + "]";
            }
            return "timestamp[" + unit + ", tz=" + ts_type->timezone() + "]";
        }
        case arrow::Type::DECIMAL128: {
            auto dec_type = std::static_pointer_cast<arrow::Decimal128Type>(type);
            return "decimal128(" + std::to_string(dec_type->precision()) + ", "
                + std::to_string(dec_type->scale()) + ")";
        }
        case arrow::Type::DECIMAL256: {
            auto dec_type = std::static_pointer_cast<arrow::Decimal256Type>(type);
            return "decimal256(" + std::to_string(dec_type->precision()) + ", "
                + std::to_string(dec_type->scale()) + ")";
        }
        case arrow::Type::TIME32: {
            auto time_type = std::static_pointer_cast<arrow::Time32Type>(type);
            return time_type->unit() == arrow::TimeUnit::SECOND
                ? "time32[s]" : "time32[ms]";
        }
        case arrow::Type::TIME64: {
            auto time_type = std::static_pointer_cast<arrow::Time64Type>(type);
            return time_type->unit() == arrow::TimeUnit::NANO
                ? "time64[ns]" : "time64[us]";
        }
        case arrow::Type::DURATION: {
            auto dur_type = std::static_pointer_cast<arrow::DurationType>(type);
            std::string unit;
            switch (dur_type->unit()) {
                case arrow::TimeUnit::SECOND: unit = "s"; break;
                case arrow::TimeUnit::MILLI: unit = "ms"; break;
                case arrow::TimeUnit::MICRO: unit = "us"; break;
                case arrow::TimeUnit::NANO: unit = "ns"; break;
            }
            return "duration[" + unit + "]";
        }
        case arrow::Type::FIXED_SIZE_BINARY: {
            auto fsb_type = std::static_pointer_cast<arrow::FixedSizeBinaryType>(type);
            return "fixed_size_binary[" + std::to_string(fsb_type->byte_width()) + "]";
        }
        case arrow::Type::STRUCT:
            return "struct";
        case arrow::Type::LIST:
            return "list";
        case arrow::Type::LARGE_LIST:
            return "large_list";
        case arrow::Type::FIXED_SIZE_LIST: {
            auto list_type = std::static_pointer_cast<arrow::FixedSizeListType>(type);
            return "fixed_size_list[" + std::to_string(list_type->list_size()) + "]";
        }
        case arrow::Type::MAP:
            return "map";
        case arrow::Type::DICTIONARY: {
            auto dict_type = std::static_pointer_cast<arrow::DictionaryType>(type);
            return "dictionary[" + typeName(dict_type->index_type()) + ", "
                + typeName(dict_type->value_type()) + "]";
        }
        default:
            return type->ToString();
    }
}

QoreHashNode* QoreArrowHelper::recordBatchToIpc(
        const std::shared_ptr<arrow::RecordBatch>& batch, ExceptionSink* xsink) {
    // Get the IPC payload
    arrow::ipc::IpcPayload payload;
    auto status = arrow::ipc::GetRecordBatchPayload(
        *batch, arrow::ipc::IpcWriteOptions::Defaults(), &payload);
    if (!status.ok()) {
        xsink->raiseException("ARROW-IPC-ERROR",
            "failed to get record batch payload: %s", status.ToString().c_str());
        return nullptr;
    }

    // data_header = payload.metadata
    SimpleRefHolder<BinaryNode> header_bin(new BinaryNode);
    header_bin->append(payload.metadata->data(), payload.metadata->size());

    // data_body = concatenated body buffers
    // Calculate total body size
    int64_t body_size = 0;
    for (size_t i = 0; i < payload.body_buffers.size(); ++i) {
        if (i && !(i % 100) && qore_check_cancel(xsink, "calculating Arrow IPC body size")) {
            return nullptr;
        }
        const auto& buf = payload.body_buffers[i];
        if (buf) {
            // Pad each buffer to 8-byte alignment
            int64_t padded = (buf->size() + 7) & ~7;
            body_size += padded;
        } else {
            // null buffer still occupies padded space (0 bytes)
        }
    }

    SimpleRefHolder<BinaryNode> body_bin(new BinaryNode);
    if (body_size > 0) {
        // Allocate capacity but reset logical size to 0 so append() works correctly
        if (body_bin->preallocate(body_size, xsink)) {
            return nullptr;
        }
        body_bin->setSize(0);
        for (size_t i = 0; i < payload.body_buffers.size(); ++i) {
            if (i && !(i % 100) && qore_check_cancel(xsink, "building Arrow IPC body")) {
                return nullptr;
            }
            const auto& buf = payload.body_buffers[i];
            if (buf && buf->size() > 0) {
                body_bin->append(buf->data(), buf->size());
                // Pad to 8-byte alignment
                int64_t pad = ((buf->size() + 7) & ~7) - buf->size();
                if (pad > 0) {
                    static const char zeros[8] = {0};
                    body_bin->append(zeros, pad);
                }
            }
        }
    }

    ReferenceHolder<QoreHashNode> result(new QoreHashNode(hashdeclArrowIpcData, xsink), xsink);
    result->setKeyValue("data_header", header_bin.release(), xsink);
    if (*xsink) {
        return nullptr;
    }
    result->setKeyValue("data_body", body_bin.release(), xsink);
    if (*xsink) {
        return nullptr;
    }

    return result.release();
}

std::shared_ptr<arrow::RecordBatch> QoreArrowHelper::ipcToRecordBatch(
        const std::shared_ptr<arrow::Schema>& schema,
        const BinaryNode* data_header, const BinaryNode* data_body, const QoreHashNode* options,
        ExceptionSink* xsink) {
    if (!data_header || data_header->size() == 0) {
        xsink->raiseException("ARROW-IPC-ERROR", "empty or missing data_header");
        return nullptr;
    }

    std::shared_ptr<arrow::Buffer> header_buf = wrapBinaryAsArrowBuffer(data_header, "data_header", xsink);
    if (*xsink) {
        return nullptr;
    }

    std::shared_ptr<arrow::Buffer> body_buf;
    if (data_body && data_body->size() > 0) {
        body_buf = wrapBinaryAsArrowBuffer(data_body, "data_body", xsink);
        if (*xsink) {
            return nullptr;
        }
    } else {
        body_buf = std::make_shared<arrow::Buffer>(nullptr, 0);
    }

    // Create a Message from the header + body
    auto msg_result = arrow::ipc::Message::Open(header_buf, body_buf);
    if (!msg_result.ok()) {
        xsink->raiseException("ARROW-IPC-ERROR",
            "failed to open IPC message: %s", msg_result.status().ToString().c_str());
        return nullptr;
    }
    auto message = std::move(msg_result).ValueUnsafe();

    // Read the RecordBatch from the message
    arrow::ipc::DictionaryMemo dict_memo;
    auto read_options = arrow::ipc::IpcReadOptions::Defaults();
    read_options.memory_pool = ReadMemoryPool::get();
    // the limit of the pool is for this thread
    read_options.use_threads = false;
    ReadMemoryPool::LimitHelper limit(getReadLimit(options, "max_uncompressed_size", default_max_uncompressed_size));
    auto batch_result = arrow::ipc::ReadRecordBatch(*message, schema, &dict_memo, read_options);
    if (!batch_result.ok()) {
        xsink->raiseException("ARROW-IPC-ERROR",
            "failed to read record batch from IPC: %s", batch_result.status().ToString().c_str());
        return nullptr;
    }
    auto batch = std::move(batch_result).ValueUnsafe();

    // reading checks only the message; the offsets and values in the buffers must be checked before they are used
    auto status = batch->ValidateFull();
    if (!status.ok()) {
        xsink->raiseException("ARROW-IPC-ERROR",
            "invalid data in record batch from IPC: %s", status.ToString().c_str());
        return nullptr;
    }
    return batch;
}

BinaryNode* QoreArrowHelper::serializeSchema(
        const std::shared_ptr<arrow::Schema>& schema, ExceptionSink* xsink) {
    auto result = arrow::ipc::SerializeSchema(*schema, arrow::default_memory_pool());
    if (!result.ok()) {
        xsink->raiseException("ARROW-IPC-ERROR",
            "failed to serialize schema: %s", result.status().ToString().c_str());
        return nullptr;
    }

    auto buf = std::move(result).ValueUnsafe();
    SimpleRefHolder<BinaryNode> bin(new BinaryNode);
    bin->append(buf->data(), buf->size());
    return bin.release();
}

std::shared_ptr<arrow::Schema> QoreArrowHelper::deserializeSchema(
        const BinaryNode* data, ExceptionSink* xsink) {
    if (!data || data->size() == 0) {
        xsink->raiseException("ARROW-IPC-ERROR", "empty or missing schema data");
        return nullptr;
    }
    auto buf = arrow::Buffer::Wrap(
        static_cast<const uint8_t*>(data->getPtr()), data->size());

    arrow::io::BufferReader reader(buf);
    arrow::ipc::DictionaryMemo dict_memo;
    auto result = arrow::ipc::ReadSchema(&reader, &dict_memo);
    if (!result.ok()) {
        xsink->raiseException("ARROW-IPC-ERROR",
            "failed to deserialize schema: %s", result.status().ToString().c_str());
        return nullptr;
    }

    auto schema = std::move(result).ValueUnsafe();
    return checkSchemaFields(*schema, max_field_depth, xsink) ? schema : nullptr;
}

BinaryNode* QoreArrowHelper::serializeSchemaPayload(
        const std::shared_ptr<arrow::Schema>& schema, ExceptionSink* xsink) {
    arrow::ipc::IpcPayload payload;
    arrow::ipc::DictionaryFieldMapper mapper(*schema);
    auto status = arrow::ipc::GetSchemaPayload(
        *schema, arrow::ipc::IpcWriteOptions::Defaults(), mapper, &payload);
    if (!status.ok()) {
        xsink->raiseException("ARROW-IPC-ERROR",
            "failed to get schema payload: %s", status.ToString().c_str());
        return nullptr;
    }

    SimpleRefHolder<BinaryNode> bin(new BinaryNode);
    bin->append(payload.metadata->data(), payload.metadata->size());
    return bin.release();
}

std::shared_ptr<arrow::Schema> QoreArrowHelper::deserializeSchemaPayload(
        const BinaryNode* data, ExceptionSink* xsink) {
    if (!data || data->size() == 0) {
        xsink->raiseException("ARROW-IPC-ERROR", "empty or missing schema payload data");
        return nullptr;
    }

    auto buf = arrow::Buffer::Wrap(
        static_cast<const uint8_t*>(data->getPtr()), data->size());

    // Open the raw flatbuffers Message (same format as record batch metadata);
    // schema messages have no body, so pass an empty shared_ptr
    auto msg_result = arrow::ipc::Message::Open(buf, std::shared_ptr<arrow::Buffer>());
    if (!msg_result.ok()) {
        xsink->raiseException("ARROW-IPC-ERROR",
            "failed to open IPC message for schema: %s",
            msg_result.status().ToString().c_str());
        return nullptr;
    }
    auto message = std::move(msg_result).ValueUnsafe();

    arrow::ipc::DictionaryMemo dict_memo;
    auto result = arrow::ipc::ReadSchema(*message, &dict_memo);
    if (!result.ok()) {
        xsink->raiseException("ARROW-IPC-ERROR",
            "failed to read schema from IPC message: %s",
            result.status().ToString().c_str());
        return nullptr;
    }

    auto schema = std::move(result).ValueUnsafe();
    return checkSchemaFields(*schema, max_field_depth, xsink) ? schema : nullptr;
}
