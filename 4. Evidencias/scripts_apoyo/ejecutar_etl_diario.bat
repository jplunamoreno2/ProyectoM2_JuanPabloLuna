@echo off
REM ===================================================================
REM FleetLogix - Carga diaria del ETL (Avance 3)
REM Lo ejecuta el Programador de tareas de Windows todos los dias.
REM Ver: 3. Documentación/Manual_ETL_DataWarehouse.pdf, seccion 7.
REM ===================================================================

REM Ir a la carpeta del proyecto (dos niveles arriba: contiene "2. Scripts")
cd /d "%~dp0..\.."

REM Python del proyecto; si no existe en este equipo, usa el del PATH
set "PYTHON=C:\Users\ACER\AppData\Local\Python\pythoncore-3.14-64\python.exe"
if not exist "%PYTHON%" set "PYTHON=python"

"%PYTHON%" "2. Scripts\05_etl_pipeline.py" diaria
exit /b %ERRORLEVEL%
