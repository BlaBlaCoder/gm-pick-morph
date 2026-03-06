package com.temporallearn.spring_temporal.validation;

import com.temporallearn.spring_temporal.models.PickInstruction;
import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;
import org.springframework.util.StringUtils;

/**
 * ConstraintValidator implementation that imposes the same rules previously
 * expressed in the manual validatePickInstruction() method.
 */
public class PickInstructionValidator implements ConstraintValidator<ValidPickInstruction, PickInstruction> {

    @Override
    public boolean isValid(PickInstruction pi, ConstraintValidatorContext context) {
        if (pi == null) {
            return false;
        }
        if (!StringUtils.hasText(pi.getPickId())) return false;
        if (!StringUtils.hasText(pi.getItem())) return false;
        if (!StringUtils.hasText(pi.getTpid())) return false;
        if (!StringUtils.hasText(pi.getPickLocation())) return false;
        if (!StringUtils.hasText(pi.getDropLocation())) return false;
        if (!StringUtils.hasText(pi.getUom())) return false;
        if (pi.getQty() <= 0) return false;
        if (pi.getPpsId() <= 0) return false;
        if (!StringUtils.hasText(pi.getBinId())) return false;
        if (!StringUtils.hasText(pi.getPpsPoint())) return false;
        if (!StringUtils.hasText(pi.getSeatName())) return false;
        if (!StringUtils.hasText(pi.getSlotref())) return false;
        if (!StringUtils.hasText(pi.getUserLoggedIn())) return false;
        return true;
    }
}