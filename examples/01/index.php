<?php
/**
 * простой пример , быстрвый стврт
 */
use fmihel\base\Base;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

Base::connect(config['server'], config['user'], config['pass'], config['baseName'], config['alias']);
$rows = Base::rows('select * from `users`', 'test');

console::table($rows);
