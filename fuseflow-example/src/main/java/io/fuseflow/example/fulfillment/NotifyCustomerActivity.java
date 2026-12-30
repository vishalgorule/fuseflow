package io.fuseflow.example.fulfillment;

import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;

import java.util.Map;

@ActivityInterface
public interface NotifyCustomerActivity {

    @ActivityMethod
    Map<String, Object> notifyCustomer(Map<String, Object> request);
}
