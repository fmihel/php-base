<?php

/**
 * пример работы с prepare execute,
 * в том числе с бинарными данными (blob) и полями дат
 */

use fmihel\base\Base;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

Base::connect(config['server'], config['user'], config['pass'], config['baseName'], config['alias']);

try {

    // -------------------------------------------------------------------------
    // 1. обновление данных: именованные плейсхолдеры ?NAME / ?ID_USER
    // -------------------------------------------------------------------------
    $prepare = Base::prepare("update `users` set NAME = ?NAME where ID_USER = ?ID_USER", 'test');

    Base::execute($prepare, ["NAME" => 'Mike', "ID_USER" => 1]);

    Base::execute($prepare, ["NAME" => 'Soma', "ID_USER" => 2]);

    Base::execute($prepare, ["NAME" => 'Boris', "ID_USER" => 3]);

    $prepare->close();

    console::log('users после update');
    $rows = Base::rows('select * from `users`', 'test');
    console::table($rows);

    // -------------------------------------------------------------------------
    // 2. вставка записи products с бинарными данными (blob) и датой
    //    тип bind определяется автоматически (i,s,d,b)
    // -------------------------------------------------------------------------
    $insert = Base::prepare(
        'insert into `products` (`NAME`,`PRICE`,`DATA`,`DATE_CREATE`) values (?NAME,?PRICE,?DATA,?DATE_CREATE)',
        'test'
    );

    // бинарные данные (blob) с нулевым байтом и байтами > 127
    $blob = "binary\x00\x01\x02\xFF data";
    $date = '2026-12-07';

    Base::execute($insert, [
        'NAME'        => 'kiwi',
        'PRICE'       => 15,
        'DATA'        => $blob,
        'DATE_CREATE' => $date,
    ]);

    $insert->close();

    $id = Base::value('select LAST_INSERT_ID()', 'test');
    console::log('добавлен product ID_PRODUCT = ' . $id);

    // -------------------------------------------------------------------------
    // 3. читаем добавленную запись и проверяем blob и дату
    // -------------------------------------------------------------------------
    $row = Base::row(
        'select `ID_PRODUCT`,`NAME`,`PRICE`,`DATA`,`DATE_CREATE` from `products` where `ID_PRODUCT` = ' . $id,
        'test'
    );

    console::log('blob DATA (hex) = ' . bin2hex($row['DATA']));
    console::log('DATE_CREATE    = ' . $row['DATE_CREATE']);

    console::log('products');
    $products = Base::rows(
        'select `ID_PRODUCT`,`NAME`,`PRICE`,`DATE_CREATE` from `products` order by `ID_PRODUCT`',
        'test'
    );
    console::table($products);

} catch (\Exception $e) {
    console::error($e);
}
