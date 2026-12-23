@echo off
setlocal
set "AXON_EXE=%~dp0axon.exe"
if not exist "%AXON_EXE%" (
  echo Error: Could not find axon.exe in the same directory as this script.
  set "ERR=1"
  goto end
)
echo Starting axon setup...
echo Review the choices in your local browser and consent explicitly to apply changes.
"%AXON_EXE%" setup
set "ERR=%ERRORLEVEL%"
if not "%ERR%"=="0" (
  echo Error: axon setup failed with exit code %ERR%.
)
:end
pause
exit /b %ERR%
