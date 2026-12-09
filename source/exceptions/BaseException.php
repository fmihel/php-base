<?php

namespace fmihel\base\exceptions;

class BaseException extends \Exception
{
    public function __construct(string $msg, string $alias = '')
    {
        parent::__construct($msg.(empty($alias) ? '' : " :$alias"), 0);
    }
}
