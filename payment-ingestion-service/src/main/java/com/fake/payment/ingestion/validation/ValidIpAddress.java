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

/** Accepts a literal IPv4 or IPv6 address, or nothing at all. Never resolves hostnames. */
@Documented
@Constraint(validatedBy = ValidIpAddressValidator.class)
@Target({FIELD, PARAMETER, ANNOTATION_TYPE, RECORD_COMPONENT})
@Retention(RetentionPolicy.RUNTIME)
public @interface ValidIpAddress {

    String message() default "is not a valid IP address";

    Class<?>[] groups() default {};

    Class<? extends Payload>[] payload() default {};
}
