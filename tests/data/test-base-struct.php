<?php

/**
 * Слепок структуры и данных базы test (снят из живой базы).
 * Используется examples/bootstrap.php для переинициализации примеров.
 * Файл сгенерирован автоматически, руками не редактируется.
 */

return [
    'order' => [
        0 => 'users',
        1 => 'products',
        2 => 'user_products',
    ],
    'tables' => [
        'products' => [
            'create' => 'CREATE TABLE `products` (
`ID_PRODUCT` int(11) NOT NULL AUTO_INCREMENT,
`NAME` varchar(32) NOT NULL,
`PRICE` int(11) NOT NULL,
`DATA` blob,
`DATE_CREATE` date NOT NULL,
`LAST_MODIFY` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
PRIMARY KEY (`ID_PRODUCT`)
) ENGINE=InnoDB AUTO_INCREMENT=3 DEFAULT CHARSET=utf8',
            'columns' => [
                0 => 'ID_PRODUCT',
                1 => 'NAME',
                2 => 'PRICE',
                3 => 'DATA',
                4 => 'DATE_CREATE',
                5 => 'LAST_MODIFY',
            ],
            'rows' => [
                0 => [
                    'ID_PRODUCT'  => '1',
                    'NAME'        => 'apple',
                    'PRICE'       => '10',
                    'DATA'        => 'data-of-apple',
                    'DATE_CREATE' => '2026-12-01',
                    'LAST_MODIFY' => '2026-12-03 09:37:48',
                ],
                1 => [
                    'ID_PRODUCT'  => '2',
                    'NAME'        => 'orange',
                    'PRICE'       => '12',
                    'DATA'        => 'data-of-orange',
                    'DATE_CREATE' => '2026-12-02',
                    'LAST_MODIFY' => '2026-12-03 09:37:48',
                ],
            ],
        ],
        'user_products' => [
            'create' => 'CREATE TABLE `user_products` (
  `ID_USER_PRODUCT` int(11) NOT NULL AUTO_INCREMENT,
  `ID_USER` int(11) NOT NULL,
  `ID_PRODUCT` int(11) NOT NULL,
  `LAST_MODIFY` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`ID_USER_PRODUCT`),
  KEY `IDX_USER_PRODUCT` (`ID_USER`,`ID_PRODUCT`)
) ENGINE=InnoDB AUTO_INCREMENT=5 DEFAULT CHARSET=utf8',
            'columns' => [
                0 => 'ID_USER_PRODUCT',
                1 => 'ID_USER',
                2 => 'ID_PRODUCT',
                3 => 'LAST_MODIFY',
            ],
            'rows' => [
                0 => [
                    'ID_USER_PRODUCT' => '1',
                    'ID_USER'         => '1',
                    'ID_PRODUCT'      => '1',
                    'LAST_MODIFY'     => '2026-12-03 10:07:22',
                ],
                1 => [
                    'ID_USER_PRODUCT' => '2',
                    'ID_USER'         => '1',
                    'ID_PRODUCT'      => '2',
                    'LAST_MODIFY'     => '2026-12-03 10:07:22',
                ],
                2 => [
                    'ID_USER_PRODUCT' => '3',
                    'ID_USER'         => '2',
                    'ID_PRODUCT'      => '1',
                    'LAST_MODIFY'     => '2026-12-03 10:07:46',
                ],
                3 => [
                    'ID_USER_PRODUCT' => '4',
                    'ID_USER'         => '3',
                    'ID_PRODUCT'      => '2',
                    'LAST_MODIFY'     => '2026-12-03 10:07:46',
                ],
            ],
        ],
        'users' => [
            'create' => 'CREATE TABLE `users` (
  `ID_USER` int(11) NOT NULL AUTO_INCREMENT,
  `NAME` varchar(32) NOT NULL,
  `AGE` int(11) NOT NULL DEFAULT \'0\',
  `UUID` varchar(32) NOT NULL DEFAULT \'\',
  `LAST_MODIFY` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`ID_USER`)
) ENGINE=InnoDB AUTO_INCREMENT=4 DEFAULT CHARSET=utf8',
            'columns' => [
                0 => 'ID_USER',
                1 => 'NAME',
                2 => 'AGE',
                3 => 'UUID',
                4 => 'LAST_MODIFY',
            ],
            'rows' => [
                0 => [
                    'ID_USER'     => '1',
                    'NAME'        => 'mike',
                    'AGE'         => '23',
                    'UUID'        => '',
                    'LAST_MODIFY' => '2026-12-03 09:32:34',
                ],
                1 => [
                    'ID_USER'     => '2',
                    'NAME'        => 'soma',
                    'AGE'         => '20',
                    'UUID'        => '',
                    'LAST_MODIFY' => '2026-12-03 09:32:51',
                ],
                2 => [
                    'ID_USER'     => '3',
                    'NAME'        => 'boris',
                    'AGE'         => '55',
                    'UUID'        => '',
                    'LAST_MODIFY' => '2026-12-03 09:33:29',
                ],
            ],
        ],
    ],
];
