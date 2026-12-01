<?php
namespace fmihel\base\exceptions;

class BaseException extends \Exception
{
    public function __construct($msg, $base = null)
    {
        parent::__construct($msg, 0);
    }
}
