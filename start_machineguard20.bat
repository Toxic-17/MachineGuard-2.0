
@echo off
title MachineGuard 2.0 - Data Engineering

echo ========================================
echo       MACHINEGUARD 2.0
echo ========================================

set "JAVA_HOME=C:\Program Files\Eclipse Adoptium\jdk-21.0.11.10-hotspot"
set "PATH=%JAVA_HOME%\bin;%PATH%"

call conda activate machineguard20

cd /d "%USERPROFILE%\Desktop\MachineGuard 2.0"

echo.
echo Java:
java -version

echo.
echo Python:
python --version

echo.
echo MachineGuard 2.0 environment is ready.
echo ========================================
cmd /k
