package com.temporallearn.spring_temporal.activities;

import java.util.Map;

public interface Executions {

    public boolean canExecute(Map<String,Object> context) ;

    public Map<String,  Object> execute(Map<String,Object> context) ;

}
