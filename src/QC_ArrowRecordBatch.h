/* -*- mode: c++; indent-tabs-mode: nil -*- */
/** @file QC_ArrowRecordBatch.h ArrowRecordBatch private data class */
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

#ifndef _QORE_QC_ARROWRECORDBATCH_H
#define _QORE_QC_ARROWRECORDBATCH_H

#include <qore/Qore.h>
#include <arrow/record_batch.h>

#include "QoreArrowHelper.h"

#include <memory>

//! Private data holder for the ArrowRecordBatch QPP class
class QoreArrowRecordBatchHolder : public AbstractPrivateData {
public:
    //! Creates the holder; a batch that was not read from binary data has no limit for its converted values
    DLLLOCAL QoreArrowRecordBatchHolder(std::shared_ptr<arrow::RecordBatch> b,
            int64_t max_converted_size = QoreArrowBudget::unlimited)
        : batch(std::move(b)), max_converted_size(max_converted_size) {
    }

    std::shared_ptr<arrow::RecordBatch> batch;
    //! The maximum size of the values that one call converts
    const int64_t max_converted_size;
};

#endif // _QORE_QC_ARROWRECORDBATCH_H
