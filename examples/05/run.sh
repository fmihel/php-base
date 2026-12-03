#!/usr/bin/env bash
cd "$(dirname "${BASH_SOURCE[0]}")" || exit 1

php ../base/test-base-recreate.php
php -d display_errors=1 -d display_startup_errors=1 -d error_reporting=E_ALL -d error_log="" index.php
