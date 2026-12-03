#!/usr/bin/env bash
cd "$(dirname "${BASH_SOURCE[0]}")" || exit 1

echo "[1/2] Переинициализация тестовой базы..."
php tests/data/test-base-recreate.php || exit 1

echo "[2/2] Запуск phpunit..."
vendor/bin/phpunit --configuration phpunit.xml "$@"
