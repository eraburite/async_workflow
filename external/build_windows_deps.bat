@echo off
setlocal enabledelayedexpansion
rem 准备 GoogleTest / Google Benchmark / spdlog 到 external/；产物不入库。
set "ROOT=%~dp0"
set "SRC=%ROOT%src"
set "INC=%ROOT%include"
set "LIB=%ROOT%lib"
if not exist "%SRC%" mkdir "%SRC%"
if not exist "%INC%" mkdir "%INC%"
if not exist "%LIB%" mkdir "%LIB%"

set "GTEST_VERSION=1.18.0"
set "BENCH_VERSION=1.10.0"
set "SPDLOG_VERSION=1.15.3"

rem ---------- GoogleTest ----------
if not exist "%SRC%\googletest-%GTEST_VERSION%" (
    powershell -NoProfile -Command "Invoke-WebRequest -Uri 'https://github.com/google/googletest/archive/refs/tags/v%GTEST_VERSION%.tar.gz' -OutFile '%SRC%\googletest.tar.gz'"
    tar -xzf "%SRC%\googletest.tar.gz" -C "%SRC%"
)
cmake -S "%SRC%\googletest-%GTEST_VERSION%" -B "%SRC%\build-gtest" -A x64 -DBUILD_GMOCK=OFF -Dgtest_force_shared_crt=ON -DCMAKE_ARCHIVE_OUTPUT_DIRECTORY="%LIB%"
if errorlevel 1 goto :fail
cmake --build "%SRC%\build-gtest" --config Release
if errorlevel 1 goto :fail
rem gtest 1.18 忽略了 CMAKE_ARCHIVE_OUTPUT_DIRECTORY，静态库落在 build-gtest\lib，需归拢到 external\lib
if exist "%SRC%\build-gtest\lib" xcopy /Y "%SRC%\build-gtest\lib\*.lib" "%LIB%\" >nul
xcopy /E /I /Y "%SRC%\googletest-%GTEST_VERSION%\googletest\include\*" "%INC%\" >nul

rem ---------- Google Benchmark ----------
if not exist "%SRC%\benchmark-%BENCH_VERSION%" (
    powershell -NoProfile -Command "Invoke-WebRequest -Uri 'https://github.com/google/benchmark/archive/refs/tags/v%BENCH_VERSION%.tar.gz' -OutFile '%SRC%\benchmark.tar.gz'"
    tar -xzf "%SRC%\benchmark.tar.gz" -C "%SRC%"
)
cmake -S "%SRC%\benchmark-%BENCH_VERSION%" -B "%SRC%\build-benchmark" -A x64 -DBENCHMARK_ENABLE_TESTING=OFF -DBENCHMARK_ENABLE_GTEST_TESTS=OFF -DBENCHMARK_ENABLE_INSTALL=OFF -DCMAKE_ARCHIVE_OUTPUT_DIRECTORY="%LIB%"
if errorlevel 1 goto :fail
cmake --build "%SRC%\build-benchmark" --config Release
if errorlevel 1 goto :fail
xcopy /E /I /Y "%SRC%\benchmark-%BENCH_VERSION%\include\*" "%INC%\" >nul

rem ---------- spdlog（header-only） ----------
if not exist "%SRC%\spdlog-%SPDLOG_VERSION%" (
    powershell -NoProfile -Command "Invoke-WebRequest -Uri 'https://github.com/gabime/spdlog/archive/refs/tags/v%SPDLOG_VERSION%.tar.gz' -OutFile '%SRC%\spdlog.tar.gz'"
    tar -xzf "%SRC%\spdlog.tar.gz" -C "%SRC%"
)
xcopy /E /I /Y "%SRC%\spdlog-%SPDLOG_VERSION%\include\*" "%INC%\" >nul

echo external deps ready: include=%INC% lib=%LIB%
exit /b 0

:fail
echo external deps build failed.
exit /b 1
