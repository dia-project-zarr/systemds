#-------------------------------------------------------------
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
#-------------------------------------------------------------

# Reads a zarr v3 store written by WriterZarr with the CRAN package "zarr"
# (an independent implementation) and writes it as MatrixMarket <expectedDir>Y.
# usage: Rscript WriterZarr_Verify.R <store> <dataset> <rows> <cols> <expectedDir>

args <- commandArgs(TRUE)

library("Matrix")
library("zarr")
options(digits=22)

store   <- args[1]
dataset <- args[2]
rows    <- as.integer(args[3])
cols    <- as.integer(args[4])

z   <- open_zarr(store, read_only = TRUE)
arr <- z[[paste0("/", dataset)]]
if (is.null(arr))
  stop("no zarr array at ", store, "/", dataset)

# metadata checks (zarr.json as written by zarr-java)
md <- arr$metadata
if (md$zarr_format != 3) stop("expected zarr v3, got ", md$zarr_format)
if (md$data_type != "float64") stop("expected float64, got ", md$data_type)
if (!identical(as.integer(arr$shape), c(rows, cols)))
  stop("expected shape ", rows, "x", cols, ", got ", paste(arr$shape, collapse = "x"))
if (as.numeric(md$fill_value) != 0) stop("expected fill value 0, got ", md$fill_value)

# By default the package returns cells equal to the fill value as NA.
# raw_read keeps them as 0 (newer versions); the NA -> 0 is a fallback for
# versions without raw_read, safe because the fill value is 0.
if ("raw_read" %in% names(arr)) arr$raw_read <- TRUE
Y <- arr$read()  # no transpose codec -> package converts C order to R order
Y[is.na(Y)] <- 0
Y <- matrix(Y, nrow = rows, ncol = cols)

writeMM(as(Y, "CsparseMatrix"), paste(args[5], "Y", sep=""))
