package com.pipeline.domain.models;

import java.util.function.Function;
import java.util.Map;

public class TransformationRule {
    private final String name;
    private final Function<Map<String, Object>, Map<String, Object>> transformation;
    private final int priority;

    public TransformationRule(String name, 
                            Function<Map<String, Object>, Map<String, Object>> transformation,
                            int priority) {
        this.name = name;
        this.transformation = transformation;
        this.priority = priority;
    }

    public Map<String, Object> apply(Map<String, Object> data) {
        return transformation.apply(data);
    }

    public String getName() { return name; }
    public int getPriority() { return priority; }
}
