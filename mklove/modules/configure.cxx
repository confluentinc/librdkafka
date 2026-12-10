#!/bin/bash
#
# C++ detection
#
# This script simply limits the checks of configure.cc


MKL_CC_WANT_CXX=1

mkl_toggle_option "Compiler" WITH_CXX "--enable-cxx" "Enable C++ support" "y"
