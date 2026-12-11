<?php

namespace fmihel\base\utils;

/** возвращает тип пригодный для передачи в ф-цию prepare */
function fieldTypeAsPrepare(string $type): string
{
    $type = strtolower($type);
    $pos  = strpos($type, '(');
    if ($pos > 0) {
        $type = substr($type, 0, $pos);
    }

    if ($type === 'string' || $type === 's' || $type === 'varchar' || $type === 'datetime') {
        return 's';
    }

    if (($type === 'int') || ($type === 'integer') || ($type === 'bigint') || ($type === 'smallint') || ($type === 'tinyint') || ($type === 'i')) {
        return 'i';
    }

    if (($type === 'float') || ($type === 'double') || ($type === 'f') || ($type === 'decimal') || ($type === 'd')) {
        return 'd';
    }

    if (($type === 'blob') || ($type === 'b')) {
        return 'b';
    }

    return 's';
}
