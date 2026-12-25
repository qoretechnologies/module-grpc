/* -*- mode: c++; indent-tabs-mode: nil -*- */
/** @file GrpcMessageShape.h counts the values that a serialized protobuf message is decoded to */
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

#ifndef _QORE_GRPC_MESSAGE_SHAPE_H
#define _QORE_GRPC_MESSAGE_SHAPE_H

#include <cstddef>
#include <cstdint>
#include <unordered_map>
#include <vector>

//! The parts of a message type that decide how many values a message is decoded to
/** Each decoded message has a value for each field of its type, also for those that the data does not have, so that a
    message of two bytes can take the memory of a large record; the number of values is therefore counted, and not the
    number of the elements in the data.
*/
class GrpcMessageShape {
public:
    //! How the value of a field is encoded
    enum Kind : unsigned char {
        VARINT,
        FIXED32,
        FIXED64,
        //! a string or binary value
        BYTES,
        MESSAGE,
        //! a map: each entry is a message with the key in field 1 and the value in field 2
        MAP,
    };

    struct Field {
        Kind kind = VARINT;
        //! the index of the message type of the value (MESSAGE, and MAP with message values)
        int type = -1;
        //! if the field is an extension: the list of its values is not one of the values of the type
        bool extension = false;
        //! if the decoder reads a value of kind MESSAGE that has a length as the message, and not as an unknown field
        bool with_length = true;
        //! if the decoder reads a value of kind MESSAGE that is a group as the message, and not as an unknown field
        bool as_group = true;
    };

    struct Type {
        //! the fields and the extensions of the type by their numbers
        std::unordered_map<uint32_t, Field> fields;
        //! the number of fields; a missing extension has no value
        size_t num_fields = 0;
        //! if the type has the option message_set_wire_format
        bool message_set = false;
    };

    //! The result of count()
    enum Result {
        OK,
        TOO_MANY,
        TOO_DEEP,
        INVALID,
    };

    //! The message types
    std::vector<Type> types;

    //! Counts the values that the data is decoded to, and stops when a limit is exceeded
    /** Data that is not well-formed is refused: the decoder refuses it, too, but it can go on after the error and build
        many values before it does, for example when the length of a nested message is greater than the rest of the
        data.  Packed values are counted, but not checked: the decoder stops at the first one that is not valid

        @param data the serialized message
        @param size the size of the message
        @param type the index of the type of the message
        @param max_values the maximum number of values; <= 0 means no limit
        @param max_depth the maximum depth of nested messages, the message itself included
        @param values the number of values counted

        No memory is allocated and no exception is thrown.
    */
    Result count(const unsigned char* data, size_t size, int type, int64_t max_values, int max_depth,
            int64_t& values) const {
        values = 0;
        const unsigned char* p = data;
        return countMessage(p, data + size, type, max_values, max_depth, values, 0);
    }

    //! Reads a varint of at most ten bytes; returns false if there is none
    static bool readVarint(const unsigned char*& p, const unsigned char* end, uint64_t& v) {
        v = 0;
        for (unsigned shift = 0; shift < 70 && p < end; shift += 7) {
            unsigned char c = *p++;
            if (shift < 64) {
                v |= static_cast<uint64_t>(c & 0x7f) << shift;
            }
            if (!(c & 0x80)) {
                return true;
            }
        }
        return false;
    }

    //! Reads the tag of a field; returns false if there is none, or if it has the field number 0
    /** A tag has at most five bytes, and the decoder ignores the bits above the lowest 32: a field must not have
        another number here than there
    */
    static bool readTag(const unsigned char*& p, const unsigned char* end, uint32_t& tag) {
        const unsigned char* start = p;
        uint64_t v;
        if (!readVarint(p, end, v) || p - start > 5) {
            return false;
        }
        tag = static_cast<uint32_t>(v);
        return tag >> 3;
    }

    //! Reads a group of any fields up to its end; returns false if it is not valid or has more than 100 levels
    static bool skipGroup(const unsigned char*& p, const unsigned char* end, uint32_t number, int depth = 100) {
        uint32_t tag;
        uint64_t v;
        while (depth > 0 && readTag(p, end, tag)) {
            switch (tag & 7) {
                case 0:
                    if (!readVarint(p, end, v)) {
                        return false;
                    }
                    break;
                case 1:
                case 5:
                    v = (tag & 7) == 1 ? 8 : 4;
                    if (v > static_cast<uint64_t>(end - p)) {
                        return false;
                    }
                    p += v;
                    break;
                case 2:
                    if (!readVarint(p, end, v) || v > static_cast<uint64_t>(end - p)) {
                        return false;
                    }
                    p += v;
                    break;
                case 3:
                    if (!skipGroup(p, end, tag >> 3, depth - 1)) {
                        return false;
                    }
                    break;
                case 4:
                    return (tag >> 3) == number;
                default:
                    return false;
            }
        }
        return false;
    }

private:
    //! Counts one message or, with a group number, the fields up to the end of the group
    /** @param type the index of the message type, or -1 if it is not known
        @param group the field number of the group that is read, or 0
    */
    Result countMessage(const unsigned char*& p, const unsigned char* end, int type, int64_t max_values, int depth,
            int64_t& values, uint32_t group) const {
        if (depth <= 0) {
            return TOO_DEEP;
        }
        const Type* t = type >= 0 ? &types[type] : nullptr;
        values += 1 + (t ? static_cast<int64_t>(t->num_fields) : 0);
        while (p < end) {
            if (max_values > 0 && values > max_values) {
                return TOO_MANY;
            }
            uint32_t tag;
            if (!readTag(p, end, tag)) {
                return INVALID;
            }
            uint32_t number = tag >> 3;
            const Field* f = nullptr;
            if (t) {
                auto i = t->fields.find(number);
                if (i != t->fields.end()) {
                    f = &i->second;
                    values += f->extension;
                }
            }
            switch (tag & 7) {
                case 0: {
                    uint64_t v;
                    if (!readVarint(p, end, v)) {
                        return INVALID;
                    }
                    ++values;
                    break;
                }
                case 1:
                case 5: {
                    size_t len = (tag & 7) == 1 ? 8 : 4;
                    if (static_cast<size_t>(end - p) < len) {
                        return INVALID;
                    }
                    p += len;
                    ++values;
                    break;
                }
                case 2: {
                    uint64_t len;
                    if (!readVarint(p, end, len) || len > static_cast<uint64_t>(end - p)) {
                        return INVALID;
                    }
                    const unsigned char* fend = p + len;
                    Result rc = countField(p, fend, f && f->with_length ? f : nullptr, max_values, depth, values);
                    if (rc != OK) {
                        return rc;
                    }
                    p = fend;
                    break;
                }
                case 3: {
                    if (t && t->message_set && number == 1) {
                        Result rc = countMessageSetItem(p, end, *t, max_values, depth - 1, values);
                        if (rc != OK) {
                            return rc;
                        }
                        break;
                    }
                    Result rc = countMessage(p, end, f && f->kind == MESSAGE && f->as_group ? f->type : -1,
                        max_values, depth - 1, values, number);
                    if (rc != OK) {
                        return rc;
                    }
                    break;
                }
                case 4:
                    if (number != group) {
                        return INVALID;
                    }
                    return max_values > 0 && values > max_values ? TOO_MANY : OK;
                default:
                    return INVALID;
            }
        }
        if (group) {
            // the group has no end
            return INVALID;
        }
        return max_values > 0 && values > max_values ? TOO_MANY : OK;
    }

    //! Counts an item of a message with the option message_set_wire_format: an extension with its number and message
    /** Only an item that has no more than a number and a message, in any order, is accepted; decoders do not agree on
        what they do with others
    */
    Result countMessageSetItem(const unsigned char*& p, const unsigned char* end, const Type& t, int64_t max_values,
            int depth, int64_t& values) const {
        if (depth <= 0) {
            return TOO_DEEP;
        }
        ++values;
        const Field* f = nullptr;
        const unsigned char* msg = nullptr;
        const unsigned char* msg_end = nullptr;
        bool has_number = false;
        uint64_t v;
        while (p < end) {
            switch (*p++) {
                // the number: field 2
                case 0x10: {
                    if (has_number || !readVarint(p, end, v)) {
                        return INVALID;
                    }
                    has_number = true;
                    ++values;
                    auto i = t.fields.find(static_cast<uint32_t>(v));
                    if (i != t.fields.end() && i->second.kind == MESSAGE) {
                        f = &i->second;
                    }
                    break;
                }
                // the message: field 3
                case 0x1a:
                    if (msg || !readVarint(p, end, v) || v > static_cast<uint64_t>(end - p)) {
                        return INVALID;
                    }
                    ++values;
                    msg = p;
                    p += v;
                    msg_end = p;
                    break;
                // the end of the item
                case 0x0c:
                    return f && msg ? countMessage(msg, msg_end, f->type, max_values, depth - 1, values, 0) : OK;
                default:
                    return INVALID;
            }
        }
        return INVALID;
    }

    //! Counts the values of a field with a length
    Result countField(const unsigned char* p, const unsigned char* end, const Field* f, int64_t max_values,
            int depth, int64_t& values) const {
        if (!f) {
            ++values;
            return OK;
        }
        switch (f->kind) {
            case VARINT:
                // packed values: each ends with a byte without the high bit; the field is one value at least, as the
                // decoder keeps it as an unknown field if it is not a packed one
                ++values;
                for (bool first = true; p < end; ++p) {
                    if (!(*p & 0x80)) {
                        values += !first;
                        first = false;
                    }
                }
                break;
            case FIXED32:
                values += end - p < 4 ? 1 : (end - p) / 4;
                break;
            case FIXED64:
                values += end - p < 8 ? 1 : (end - p) / 8;
                break;
            case BYTES:
                ++values;
                break;
            case MESSAGE:
                return countMessage(p, end, f->type, max_values, depth - 1, values, 0);
            case MAP:
                return countMapEntry(p, end, f->type, max_values, depth - 1, values);
        }
        return OK;
    }

    //! Counts the values of a map entry; an entry without a value has the default value of its type
    Result countMapEntry(const unsigned char* p, const unsigned char* end, int type, int64_t max_values, int depth,
            int64_t& values) const {
        if (depth <= 0) {
            return TOO_DEEP;
        }
        // the key and the value, with all fields of a message
        values += 2 + (type >= 0 ? static_cast<int64_t>(types[type].num_fields) : 0);
        bool found = false;
        // an entry has two fields; the decoder can keep the others as unknown fields.  The first two are not counted,
        // also if they are unknown: an entry takes much less memory than its values are estimated at
        for (int fields = 0; p < end; ++fields) {
            if (fields >= 2) {
                ++values;
            }
            uint32_t tag;
            uint64_t len;
            if (!readTag(p, end, tag)) {
                return INVALID;
            }
            switch (tag & 7) {
                case 0:
                    if (!readVarint(p, end, len)) {
                        return INVALID;
                    }
                    break;
                case 1:
                case 5: {
                    size_t size = (tag & 7) == 1 ? 8 : 4;
                    if (static_cast<size_t>(end - p) < size) {
                        return INVALID;
                    }
                    p += size;
                    break;
                }
                case 2: {
                    if (!readVarint(p, end, len) || len > static_cast<uint64_t>(end - p)) {
                        return INVALID;
                    }
                    const unsigned char* fend = p + len;
                    if (type >= 0 && (tag >> 3) == 2) {
                        if (!found) {
                            // the message is counted with its fields instead of the default value
                            found = true;
                            values -= 1 + static_cast<int64_t>(types[type].num_fields);
                        }
                        Result rc = countMessage(p, fend, type, max_values, depth - 1, values, 0);
                        if (rc != OK) {
                            return rc;
                        }
                    }
                    p = fend;
                    break;
                }
                case 3: {
                    // an unknown group
                    Result rc = countMessage(p, end, -1, max_values, depth - 1, values, tag >> 3);
                    if (rc != OK) {
                        return rc;
                    }
                    break;
                }
                default:
                    return INVALID;
            }
        }
        return OK;
    }
};

#endif // _QORE_GRPC_MESSAGE_SHAPE_H
