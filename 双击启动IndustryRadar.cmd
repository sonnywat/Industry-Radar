@echo off
chcp 65001 >nul
setlocal

if defined IRA_PYTHON (
    if not exist "%IRA_PYTHON%" (
        >&2 echo IRA_PYTHON not found: "%IRA_PYTHON%"
        pause
        exit /b 1
    )
    set "PY_CMD="%IRA_PYTHON%""
) else (
    where python >nul 2>nul
    if not errorlevel 1 (
        set "PY_CMD=python"
    ) else (
        where py >nul 2>nul
        if not errorlevel 1 (
            set "PY_CMD=py -3"
        ) else (
            >&2 echo Python 3 not found on PATH. Install Python 3.11+ or set IRA_PYTHON.
            pause
            exit /b 1
        )
    )
)

if "%~1"=="" (
    %PY_CMD% -B -X utf8 "%~dp0run.py" --menu
) else (
    %PY_CMD% -B -X utf8 "%~dp0run.py" %*
)

set "IRA_EXIT=%ERRORLEVEL%"
if not "%IRA_EXIT%"=="0" (
    >&2 echo Launcher exited with code %IRA_EXIT%.
    pause
)
exit /b %IRA_EXIT%
