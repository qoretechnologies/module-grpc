/* -*- mode: c++; indent-tabs-mode: nil -*- */
/** @file QoreArrowHelper.h Arrow <-> Qore data conversion helpers */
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

#ifndef _QORE_ARROW_HELPER_H
#define _QORE_ARROW_HELPER_H

#include <qore/Qore.h>

#ifndef _QORE_HAS_CHECKED_VALUE_HOLDER
#error this module requires Qore 3.0 or later with QoreCheckedValueHolder
#endif

#include <arrow/api.h>
#include <arrow/ipc/api.h>

#ifdef QORE_GRPC_HAVE_COLUMNAR_RESULT_V2
#include <qore/QoreColumnarResult.h>
#endif

#include <limits>
#include <memory>
#include <string>

//! The limit for the estimated size of the Qore values made from Arrow data
/** Each allocation is taken from the budget before it is made; plain values are taken with the list that holds them
*/
class QoreArrowBudget {
public:
    //! No limit
    static constexpr int64_t unlimited = std::numeric_limits<int64_t>::max();

    //! The estimated size of a string, binary, date or list, without its contents
    static constexpr int64_t node_size = 64;
    //! The estimated size of an integer that does not fit in a QoreValue
    static constexpr int64_t int_node_size = 32;
    //! The estimated size of a number
    static constexpr int64_t number_size = 128;
    //! The estimated size of a hash without its members; an empty hash needs less
    static constexpr int64_t hash_size = 232;
    //! The estimated size of a hash member without its key and value
    static constexpr int64_t member_size = 80;

    DLLLOCAL explicit QoreArrowBudget(int64_t max) : max(max), left(max) {
    }

    //! Takes the size of a number of elements; returns false with an exception if it is more than what is left
    DLLLOCAL bool take(int64_t count, int64_t size, ExceptionSink* xsink) {
        // no sizes are added before the comparison, so that nothing can overflow
        if (count > 0 && size > 0) {
            if (count > left / size) {
                xsink->raiseException("ARROW-IPC-ERROR", "the converted values of the record batch need more than the "
                    "maximum of " QLLD " bytes", static_cast<int64>(max));
                return false;
            }
            left -= count * size;
        }
        return true;
    }

    //! Returns the estimated size of a value of the type in a list, without the contents of strings, lists and hashes
    /** The size of an integer that does not fit in a QoreValue, and of the value of a union, depends on the value; it
        is taken when the value is converted.
    */
    DLLLOCAL static int64_t getValueSize(const arrow::DataType& type);

private:
    int64_t max;
    int64_t left;
};

//! Helper class for converting between Arrow data and Qore data structures
class QoreArrowHelper {
public:
    //! Convert an Arrow Array column to a Qore list
    /** @param array the Arrow array
        @param budget the limit for the size of the values
        @param xsink exception sink
        @return a new QoreListNode with the array values, or nullptr on error
    */
    DLLLOCAL static QoreListNode* arrayToList(const std::shared_ptr<arrow::Array>& array, QoreArrowBudget& budget,
        ExceptionSink* xsink);

    //! Build an Arrow Array from a Qore list
    /** @param type the Arrow data type
        @param list the Qore list of values
        @param column the name of the column for exceptions
        @param xsink exception sink
        @return a new Arrow Array, or nullptr on error
    */
    DLLLOCAL static std::shared_ptr<arrow::Array> listToArray(
        const std::shared_ptr<arrow::DataType>& type,
        const QoreListNode* list, const char* column, ExceptionSink* xsink);

    //! Convert an Arrow Schema to a Qore hash (ArrowSchemaInfo)
    /** @param schema the Arrow schema
        @param xsink exception sink
        @return a new QoreHashNode with schema info
    */
    DLLLOCAL static QoreHashNode* schemaToHash(const std::shared_ptr<arrow::Schema>& schema,
        ExceptionSink* xsink);

    //! Convert a Qore ArrowFieldInfo hash list to an Arrow Schema
    /** @param fields the Qore list of field info hashes
        @param metadata optional metadata hash
        @param xsink exception sink
        @return a new Arrow Schema, or nullptr on error
    */
    DLLLOCAL static std::shared_ptr<arrow::Schema> hashToSchema(
        const QoreListNode* fields, const QoreHashNode* metadata, ExceptionSink* xsink);

    //! Parse an Arrow data type name string to an Arrow DataType
    /** @param type_name the type name (e.g., "int32", "utf8", "timestamp[us, tz=UTC]")
        @param xsink exception sink
        @return the Arrow DataType, or nullptr on error
    */
    DLLLOCAL static std::shared_ptr<arrow::DataType> parseTypeName(const std::string& type_name,
        ExceptionSink* xsink);

    //! Get the string representation of an Arrow data type
    /** @param type the Arrow data type
        @return the type name string
    */
    DLLLOCAL static std::string typeName(const std::shared_ptr<arrow::DataType>& type);

    //! Build a field info hash (ArrowFieldInfo) from an Arrow field
    /** @param field the Arrow field
        @param xsink exception sink
        @return a new QoreHashNode with field info
    */
    DLLLOCAL static QoreHashNode* fieldToHash(const std::shared_ptr<arrow::Field>& field,
        ExceptionSink* xsink);

    //! Convert an Arrow KeyValueMetadata to a Qore hash
    /** @param metadata the Arrow metadata
        @param xsink exception sink
        @return a new QoreHashNode, or nullptr if metadata is null
    */
    DLLLOCAL static QoreHashNode* metadataToHash(
        const std::shared_ptr<const arrow::KeyValueMetadata>& metadata,
        ExceptionSink* xsink);

    //! Convert a Qore hash to Arrow KeyValueMetadata
    /** @param hash the Qore hash
        @param xsink optional exception sink for cancellation
        @return Arrow KeyValueMetadata, or nullptr if hash is null
    */
    DLLLOCAL static std::shared_ptr<arrow::KeyValueMetadata> hashToMetadata(
        const QoreHashNode* hash, ExceptionSink* xsink = nullptr);

    //! Serialize a RecordBatch to IPC data_header + data_body pair
    /** @param batch the record batch
        @param xsink exception sink
        @return a hash with "data_header" (binary) and "data_body" (binary), or nullptr on error
    */
    DLLLOCAL static QoreHashNode* recordBatchToIpc(
        const std::shared_ptr<arrow::RecordBatch>& batch, ExceptionSink* xsink);

    //! Deserialize a RecordBatch from IPC data_header + data_body
    /** @param schema the Arrow schema
        @param data_header the IPC message header (flatbuffer)
        @param data_body the IPC message body (raw buffers)
        @param options an optional ArrowReadOptions hash
        @param xsink exception sink
        @return a new RecordBatch, or nullptr on error
    */
    DLLLOCAL static std::shared_ptr<arrow::RecordBatch> ipcToRecordBatch(
        const std::shared_ptr<arrow::Schema>& schema,
        const BinaryNode* data_header, const BinaryNode* data_body, const QoreHashNode* options,
        ExceptionSink* xsink);

    //! Returns the limit for converted values from an optional ArrowReadOptions hash
    DLLLOCAL static int64_t getMaxConvertedSize(const QoreHashNode* options);

#ifdef QORE_GRPC_HAVE_COLUMNAR_RESULT_V2
    //! Converts a Qore ColumnarResult to an Arrow RecordBatch
    /** @param result the Qore columnar result
        @param xsink exception sink
        @return a new Arrow RecordBatch, or nullptr on error
    */
    DLLLOCAL static std::shared_ptr<arrow::RecordBatch> columnarResultToRecordBatch(
        const QoreColumnarResult* result, ExceptionSink* xsink);

    //! Converts an Arrow RecordBatch to a Qore ColumnarResult
    /** @param batch the Arrow record batch
        @param xsink exception sink
        @return a new QoreColumnarResult, or nullptr on error
    */
    DLLLOCAL static QoreColumnarResult* recordBatchToColumnarResult(
        const std::shared_ptr<arrow::RecordBatch>& batch, QoreArrowBudget& budget, ExceptionSink* xsink);
#endif

    //! Serialize a Schema to IPC bytes (encapsulated stream format)
    /** Used for SchemaResult.schema and FlightInfo.schema fields.
        @param schema the Arrow schema
        @param xsink exception sink
        @return a new BinaryNode with IPC-serialized schema, or nullptr on error
    */
    DLLLOCAL static BinaryNode* serializeSchema(
        const std::shared_ptr<arrow::Schema>& schema, ExceptionSink* xsink);

    //! Deserialize a Schema from IPC bytes (encapsulated stream format)
    /** Used for SchemaResult.schema and FlightInfo.schema fields.
        @param data the IPC-serialized schema bytes
        @param xsink exception sink
        @return a new Arrow Schema, or nullptr on error
    */
    DLLLOCAL static std::shared_ptr<arrow::Schema> deserializeSchema(
        const BinaryNode* data, ExceptionSink* xsink);

    //! Serialize a Schema to IPC payload metadata (raw flatbuffers Message)
    /** Used for FlightData.data_header — the same format as record batch metadata.
        @param schema the Arrow schema
        @param xsink exception sink
        @return a new BinaryNode with the raw IPC Message bytes, or nullptr on error
    */
    DLLLOCAL static BinaryNode* serializeSchemaPayload(
        const std::shared_ptr<arrow::Schema>& schema, ExceptionSink* xsink);

    //! Deserialize a Schema from IPC payload metadata (raw flatbuffers Message)
    /** Used for FlightData.data_header.
        @param data the raw IPC Message bytes
        @param xsink exception sink
        @return a new Arrow Schema, or nullptr on error
    */
    DLLLOCAL static std::shared_ptr<arrow::Schema> deserializeSchemaPayload(
        const BinaryNode* data, ExceptionSink* xsink);

private:
    //! Convert a single Arrow scalar value to a Qore value
    DLLLOCAL static QoreValue scalarToQore(const std::shared_ptr<arrow::Array>& array,
        int64_t index, QoreArrowBudget& budget, ExceptionSink* xsink);

    //! The maximum depth of nested fields in a schema made from field definitions
    static constexpr int max_field_depth = 128;

    //! Append a Qore value to an Arrow ArrayBuilder
    /** @a column and @a row give the position of the value for exceptions; @a null_bytes is the size of the null values
        of the column so far
    */
    DLLLOCAL static bool appendToBuilder(arrow::ArrayBuilder* builder,
        const std::shared_ptr<arrow::DataType>& type,
        QoreValue val, const char* column, size_t row, int64_t& null_bytes, ExceptionSink* xsink);

    //! Parse a field from an ArrowFieldInfo hash
    /** @a depth is the depth of the field in the schema; a field of the schema itself has depth 1
    */
    DLLLOCAL static std::shared_ptr<arrow::Field> hashToField(
        const QoreHashNode* field_hash, int depth, ExceptionSink* xsink);

    //! Parse a child field of the field with the given name and depth
    DLLLOCAL static std::shared_ptr<arrow::Field> childToField(
        const QoreListNode* children, size_t i, const char* name, int depth, ExceptionSink* xsink);
};

#endif // _QORE_ARROW_HELPER_H
