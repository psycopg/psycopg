@echo on

pip install delvewheel wheel

pwsh -File .\tools\ci\build_libpq.ps1
if errorlevel 1 exit /b 1

pipx install .\tools\ci\pg_config_vcpkg_stub\
