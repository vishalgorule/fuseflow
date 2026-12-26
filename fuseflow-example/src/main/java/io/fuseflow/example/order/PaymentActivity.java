package io.fuseflow.example.order;

import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;

import java.util.Map;

/**
 * Example payment activity contract.
 */
@ActivityInterface
public interface PaymentActivity {

    @ActivityMethod
    Map<String, Object> charge(Map<String, Object> request);
}
