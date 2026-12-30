package io.fuseflow.example.fulfillment;

import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;

import java.util.Map;

@ActivityInterface
public interface ValidateOrderActivity {

    @ActivityMethod
    Map<String, Object> validate(Map<String, Object> request);
}
