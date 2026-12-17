@echo off
chcp 65001 >nul
cd /d "%~dp0"
javac -encoding UTF-8 *.java
if errorlevel 1 (
    echo Compile failed!
    pause
    exit /b 1
)
set "TARGET=%~1"
if "%TARGET%"=="" set "TARGET=ALL"
java -Dfile.encoding=UTF-8 -Dstdout.encoding=UTF-8 -cp . Main %TARGET%
pause
