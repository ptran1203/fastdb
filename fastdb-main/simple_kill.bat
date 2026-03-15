@echo off
echo Node Killer - Simulate Failures
echo ================================

if "%1"=="" (
    echo Usage: simple_kill.bat [1^|2^|3]
    echo.
    echo Kill node by port:
    echo   simple_kill.bat 1    - Kill process on port 8001 ^(Node 1 - Primary^)
    echo   simple_kill.bat 2    - Kill process on port 8002 ^(Node 2 - Backup^)
    echo   simple_kill.bat 3    - Kill process on port 8003 ^(Node 3 - Backup^)
    echo.
    goto :end
)

set NODE=%1

if "%NODE%"=="1" (
    set PORT=8001
    set TYPE=Primary
) else if "%NODE%"=="2" (
    set PORT=8002
    set TYPE=Backup
) else if "%NODE%"=="3" (
    set PORT=8003
    set TYPE=Backup
) else (
    echo Error: Use 1, 2, or 3
    goto :end
)

echo Killing Node %NODE% ^(%TYPE% on port %PORT%^)...

REM Kill by port using netstat
for /f "tokens=5" %%a in ('netstat -ano ^| findstr ":%PORT% "') do taskkill /f /pid %%a >nul 2>&1

echo Node %NODE% killed!
echo.
echo To restart:
echo   cd cmd\server
if "%NODE%"=="1" echo   start /B go run server.go 1 8001 true
if "%NODE%"=="2" echo   start /B go run server.go 2 8002 false  
if "%NODE%"=="3" echo   start /B go run server.go 3 8003 false

:end