<?php


require_once __DIR__ . '/../vendor/autoload.php';
require_once __DIR__.'/config.php';

// use fmihel\base\Base;
use fmihel\console;

// Base::connect(config['server'], config['user'], config['pass'], config['baseName'], config['alias']);
console::log('start');
try {
    mysqli_report(MYSQLI_REPORT_ERROR | MYSQLI_REPORT_STRICT);
    // mysqli_report(MYSQLI_REPORT_OFF);
    $db = mysqli_init();
    $db->real_connect(
        config['server'],
        config['user'],
        config['pass'],
        config['baseName'],
    );

    // if (!$ok) {
    //throw new \Exception('error connect');
    // }
    $result = mysqli_query($db, 'selects * from `users` where 1<0;');
    throw new \Exception('error connect');
    // console::log($result);
    // } catch (\mysqli_sql_exception $e) {
    // console::log('sql execpt', mysqli_connect_errno(), mysqli_connect_error(), mysqli_error());
    // console::log('mysqli_sql_exception', mysqli_error($db), mysqli_errno($db), );
    // console::log($th);
} catch (\Throwable $th) {
    console::log('Throable', $th->getMessage(), $th->getCode());

};

console::log('stop');
