package com.fake.payment.ingestion.validation;

import com.fake.payment.common.CurrencyConverter;
import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;

public class SupportedCurrencyValidator implements ConstraintValidator<SupportedCurrency, String> {

    private final CurrencyConverter converter;

    public SupportedCurrencyValidator(CurrencyConverter converter) {
        this.converter = converter;
    }

    @Override
    public boolean isValid(String value, ConstraintValidatorContext context) {
        // Null is @NotBlank's business, not ours.
        if (value == null) {
            return true;
        }
        if (converter.supports(value)) {
            return true;
        }
        context.disableDefaultConstraintViolation();
        context.buildConstraintViolationWithTemplate(
                        "is not a supported currency (supported: " + converter.supportedCurrencies() + ")")
                .addConstraintViolation();
        return false;
    }
}
