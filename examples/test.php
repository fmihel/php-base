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
    $ok = @$db->real_connect(
        config['server'],
        config['user'],
        config['pass'],
        config['baseName'],
    );

    if (!$ok) {
        throw new \Exception('error connect');
    }
    $result = mysqli_query($db, 'selects * from `users` where 1<0;');
    console::log($result);

} catch (\Exception $th) {
    console::log('except');
    // console::log($th);
};

console::log('stop');
