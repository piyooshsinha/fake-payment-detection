package com.fake.payment.ingestion.validation;

import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;

import java.util.regex.Pattern;

public class ValidIpAddressValidator implements ConstraintValidator<ValidIpAddress, String> {

    private static final Pattern IPV4 = Pattern.compile(
            "^((25[0-5]|2[0-4]\\d|1\\d{2}|[1-9]?\\d)\\.){3}(25[0-5]|2[0-4]\\d|1\\d{2}|[1-9]?\\d)$");

    // Deliberately permissive: hex groups and colons, optionally with a "::" elision and an
    // embedded IPv4 tail. The goal is to reject junk before it reaches the IP fan-out rule,
    // not to be a conformance checker.
    private static final Pattern IPV6 = Pattern.compile(
            "^(([0-9A-Fa-f]{1,4}:){1,7}:|::([0-9A-Fa-f]{1,4}:){0,6}|([0-9A-Fa-f]{1,4}:){1,7}[0-9A-Fa-f]{1,4}"
                    + "|([0-9A-Fa-f]{1,4}:){1,6}:[0-9A-Fa-f]{1,4}|::)"
                    + "([0-9A-Fa-f]{1,4}|((25[0-5]|2[0-4]\\d|1\\d{2}|[1-9]?\\d)\\.){3}(25[0-5]|2[0-4]\\d|1\\d{2}|[1-9]?\\d))?$");

    private static final int MAX_LENGTH = 45;

    @Override
    public boolean isValid(String value, ConstraintValidatorContext context) {
        if (value == null || value.isEmpty()) {
            return true; // optional field
        }
        if (value.length() > MAX_LENGTH) {
            return false;
        }
        return IPV4.matcher(value).matches() || IPV6.matcher(value).matches();
    }
}
