@echo off
chcp 65001 > nul
cd /d "%~dp0"
php ../base/test-base-recreate.php
php -d display_errors=1 -d display_startup_errors=1 -d error_reporting=E_ALL -d error_log="" index.php