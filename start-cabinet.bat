@echo off
chcp 65001 >nul
setlocal
pushd "%~dp0" || exit /b 1

set "CABINET_DEMO_VENV=%LOCALAPPDATA%\UKassa_Hack\cabinet-demo-venv"
set "CABINET_DEMO_PYTHON=%CABINET_DEMO_VENV%\Scripts\python.exe"

if exist "%CABINET_DEMO_PYTHON%" goto dependencies
echo [*] Создаю окружение для ЛК...
for %%V in (312 313 314 311) do (
    if exist "%LOCALAPPDATA%\Programs\Python\Python%%V\python.exe" (
        "%LOCALAPPDATA%\Programs\Python\Python%%V\python.exe" -m venv "%CABINET_DEMO_VENV%"
        if not errorlevel 1 goto dependencies
        goto failed
    )
)
py -3 -c "import sys; sys.exit(sys.version_info < (3, 11))" >nul 2>nul
if not errorlevel 1 (
    py -3 -m venv "%CABINET_DEMO_VENV%"
    if not errorlevel 1 goto dependencies
    goto failed
)
python -c "import sys; sys.exit(sys.version_info < (3, 11))" >nul 2>nul
if not errorlevel 1 (
    python -m venv "%CABINET_DEMO_VENV%"
    if not errorlevel 1 goto dependencies
    goto failed
)
echo [!] Установите Python 3.11 или новее и повторите запуск.
goto failed

:dependencies
if exist "%CABINET_DEMO_VENV%\dependencies-ready" goto launch
echo [*] Устанавливаю зависимости. Это нужно при первом запуске.
"%CABINET_DEMO_PYTHON%" -m pip install --disable-pip-version-check -r cabinet\requirements.txt
if errorlevel 1 goto failed
>"%CABINET_DEMO_VENV%\dependencies-ready" echo ok

:launch
echo [*] Запускаю демо ЛК. Для остановки нажмите Ctrl+C.
"%CABINET_DEMO_PYTHON%" -B -m cabinet.tests.demo --open-browser %*
if errorlevel 1 goto failed
popd
exit /b 0

:failed
echo [!] Запуск не завершился. Проверьте сообщение выше.
popd
pause
exit /b 1
