package com.fake.payment.ingestion.validation;

import jakarta.validation.Constraint;
import jakarta.validation.Payload;

import java.lang.annotation.Documented;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import static java.lang.annotation.ElementType.ANNOTATION_TYPE;
import static java.lang.annotation.ElementType.FIELD;
import static java.lang.annotation.ElementType.PARAMETER;
import static java.lang.annotation.ElementType.RECORD_COMPONENT;

/**
 * Rejects currencies the processor holds no conversion rate for. Catching this at the edge
 * keeps unevaluable payments out of the stream instead of pushing them to the dead-letter
 * topic where nobody is waiting on a response.
 */
@Documented
@Constraint(validatedBy = SupportedCurrencyValidator.class)
@Target({FIELD, PARAMETER, ANNOTATION_TYPE, RECORD_COMPONENT})
@Retention(RetentionPolicy.RUNTIME)
public @interface SupportedCurrency {

    String message() default "is not a supported currency";

    Class<?>[] groups() default {};

    Class<? extends Payload>[] payload() default {};
}
