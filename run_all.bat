@echo off
set ROOT=%~dp0
set OUTDIR=C:\TP2_run

echo A fechar processos anteriores (se existirem)...
taskkill /F /IM "Gateway.exe"  >nul 2>&1
taskkill /F /IM "Servidor.exe" >nul 2>&1
taskkill /F /IM "Sensor.exe"   >nul 2>&1
taskkill /F /IM "dotnet.exe"   >nul 2>&1
taskkill /F /IM "python.exe"   >nul 2>&1
timeout /t 3 /nobreak >nul

echo A publicar projetos para pasta local (fora do OneDrive)...
if not exist "%OUTDIR%" mkdir "%OUTDIR%"

dotnet publish "%ROOT%Servidor" -c Release -o "%OUTDIR%\Servidor" --nologo -v q 2>nul
echo  [OK] Servidor

dotnet publish "%ROOT%Gateway"  -c Release -o "%OUTDIR%\Gateway"  --nologo -v q 2>nul
echo  [OK] Gateway

dotnet publish "%ROOT%Sensor"   -c Release -o "%OUTDIR%\Sensor"   --nologo -v q 2>nul
echo  [OK] Sensor

rem Copiar ficheiros de dados necessarios
if not exist "%OUTDIR%\Servidor\Web" mkdir "%OUTDIR%\Servidor\Web"
copy /Y "%ROOT%Servidor\Web\dashboard.html" "%OUTDIR%\Servidor\Web\dashboard.html" >nul

rem Apagar base de dados antiga (evita sensores fantasma de runs anteriores)
if exist "%OUTDIR%\Servidor\data\server.db" (
    del /F /Q "%OUTDIR%\Servidor\data\server.db"
    echo  [OK] Base de dados anterior apagada
)

echo A abrir todos os componentes do TP2...

start "PreprocessingService" cmd /k "cd /d %ROOT%PreprocessingService && python preprocessing_server.py"
timeout /t 2 /nobreak >nul

start "AnalysisService" cmd /k "cd /d %ROOT%AnalysisService && python analysis_server.py"
timeout /t 2 /nobreak >nul

start "Servidor" cmd /k "cd /d %OUTDIR%\Servidor && Servidor.exe"
timeout /t 5 /nobreak >nul

start "Gateway zona1" cmd /k "cd /d %OUTDIR%\Gateway && Gateway.exe zona1"
timeout /t 3 /nobreak >nul

start "Sensor zona1" cmd /k "cd /d %OUTDIR%\Sensor && Sensor.exe zona1 auto"
timeout /t 3 /nobreak >nul

echo A abrir dashboard...
start "" "http://localhost:8080"
