<?php

/**
 * несколько вариантов результата поумолчани, на случай ошибок
 * или несуществующего результата
 * По умолчанию установлен режим Exception
 */

use fmihel\base\Base;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

Base::connect(config);

function debugUsers()
{
    $rows = Base::rows("select * from `users`", 'test');
    console::table($rows);
}

try {

    console::log('charset', Base::charSet('test'));
    $res = Base::query('insert into `users` (NAME,AGE) value ("русский",444)', 'test', ['coding' => 'cp1251']);
    $res = Base::query('insert into `users` (NAME,AGE) value ("русский",444)', 'test');
    console::log('charset', Base::charSet('test'));
    console::log($res);
} catch (\Exception $e) {
    console::log('exception ');
}
exit;


try {
    $row = Base::row('select * from `users` where ID_USER = 5', 'test');
    console::log($row);
} catch (\Exception $e) {
    console::log('exception');
}

try {
    $rows = Base::rows('select * from `users`', 'test');
    console::table($rows);

} catch (\Exception $e) {
    console::log('exception ');
}


try {
    // error in syntax
    $rows = Base::rows('selecSSt * from `users` where ID_USER = 5', 'test');
    console::log('result', $rows);

} catch (\Exception $e) {
    console::log('exception ');
}

try {
    $res = Base::query('update `users` set NAME="-update-" where ID_USER=1', 'test');
    console::log($res);
} catch (\Exception $e) {
    console::log('exception ');
}

try {
    // обновление несуществующей записи
    $res = Base::query('update `users` set NAME="-update-" where ID_USER=5', 'test');
    console::log($res);
} catch (\Exception $e) {
    console::log('exception ');
}

try {
    // $res = Base::query('insert into `users` (NAME,AGE) value ("русский",444)', 'test');
    // console::log($res);
} catch (\Exception $e) {
    console::log('exception ');
}
