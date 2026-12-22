<?php

namespace fmihel\base\exceptions;

class MethodIsNotDefined extends BaseException
{
    public function __construct(string $method)
    {
        parent::__construct("$method is not defined");
    }
}
