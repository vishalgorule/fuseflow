package io.fuseflow.example.fulfillment;

import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;

import java.util.Map;

@ActivityInterface
public interface ReserveInventoryActivity {

    @ActivityMethod
    Map<String, Object> reserve(Map<String, Object> request);
}
