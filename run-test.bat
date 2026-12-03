@echo off
chcp 65001 > nul
cd /d "%~dp0"

echo [1/2] Переинициализация тестовой базы...
php tests\data\test-base-recreate.php
if errorlevel 1 (
    echo Ошибка переинициализации тестовой базы
    exit /b 1
)

echo [2/2] Запуск phpunit...
if exist vendor\bin\phpunit.bat (
    call vendor\bin\phpunit.bat --configuration phpunit.xml %*
) else (
    call vendor\bin\phpunit --configuration phpunit.xml %*
)
