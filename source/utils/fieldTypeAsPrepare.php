<?php

namespace fmihel\base\utils;

use fmihel\base\exceptions\BaseException;

/** возвращает тип пригодный для передачи в ф-цию prepare */
function fieldTypeAsPrepare(string $type): string
{
    $type = strtolower($type);

    if ($type === 'string' || $type === 's') {
        return 's';
    }

    if (($type === 'int') || ($type === 'integer') || ($type === 'i')) {
        return 'i';
    }

    if (($type === 'float') || ($type === 'double') || ($type === 'f') || ($type === 'd')) {
        return 'd';
    }

    if (($type === 'blob') || ($type === 'b')) {
        return 'b';
    }

    throw new BaseException("uncknown $type");
}
