package com.temporallearn.spring_temporal.validation;

import jakarta.validation.Constraint;
import jakarta.validation.Payload;
import java.lang.annotation.Documented;
import java.lang.annotation.Retention;
import java.lang.annotation.Target;

import static java.lang.annotation.ElementType.*;
import static java.lang.annotation.RetentionPolicy.RUNTIME;

/**
 * Custom constraint annotation to validate PickInstruction objects.
 * <p>
 * Intended use: annotate a method parameter or field with {@code @ValidPickInstruction}
 * and then invoke the validator (Spring will automatically trigger checks when using
 * {@code @Validated} on the enclosing class/controller).
 */
@Documented
@Constraint(validatedBy = PickInstructionValidator.class)
@Target({ TYPE, ANNOTATION_TYPE, PARAMETER })
@Retention(RUNTIME)
public @interface ValidPickInstruction {
    String message() default "Invalid pick instruction payload";
    Class<?>[] groups() default {};
    Class<? extends Payload>[] payload() default {};
}