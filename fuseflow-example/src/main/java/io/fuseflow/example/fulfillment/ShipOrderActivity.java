package io.fuseflow.example.fulfillment;

import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;

import java.util.Map;

@ActivityInterface
public interface ShipOrderActivity {

    @ActivityMethod
    Map<String, Object> ship(Map<String, Object> request);
}
