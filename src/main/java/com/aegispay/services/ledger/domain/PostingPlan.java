package com.aegispay.services.ledger.domain;

import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Pure domain factory producing mathematically balanced double-entry postings.
 */
public final class PostingPlan {
    public static final String BUYER_CLEARING = "buyer-clearing";
    public static final String MERCHANT_PAYABLE = "merchant-payable";
    public static final String PLATFORM_FEE = "platform-fee";
    private static final BigDecimal BPS_DIVISOR = new BigDecimal("10000");

    private PostingPlan() {}

    public static JournalEntry forCapture(
            String entryId,
            TenantId tenantId,
            String paymentId,
            Money grossAmount,
            int feeBps,
            Instant postedAt) {
        if (!grossAmount.isPositive()) {
            throw new IllegalArgumentException("Captured amount must be positive");
        }
        if (feeBps < 0 || feeBps > 10_000) {
            throw new IllegalArgumentException("feeBps must be between 0 and 10000");
        }
        int scale = Math.max(grossAmount.currency().getDefaultFractionDigits(), 0);
        BigDecimal rawFeeAmount = grossAmount.amount()
                .multiply(BigDecimal.valueOf(feeBps))
                .divide(BPS_DIVISOR, scale, RoundingMode.HALF_UP);
        Money feeAmount = new Money(rawFeeAmount, grossAmount.currency());
        Money merchantNetAmount = grossAmount.subtract(feeAmount);

        List<JournalLine> lines = new ArrayList<>(3);
        lines.add(new JournalLine(BUYER_CLEARING, EntryDirection.DEBIT, grossAmount));
        if (merchantNetAmount.isPositive()) {
            lines.add(new JournalLine(MERCHANT_PAYABLE, EntryDirection.CREDIT, merchantNetAmount));
        }
        if (feeAmount.isPositive()) {
            lines.add(new JournalLine(PLATFORM_FEE, EntryDirection.CREDIT, feeAmount));
        }
        return new JournalEntry(entryId, tenantId, paymentId, "Capture settlement", lines, postedAt, 1);
    }

    public static JournalEntry forRefund(
            String entryId,
            TenantId tenantId,
            String paymentId,
            Money refundAmount,
            Instant postedAt) {
        List<JournalLine> lines = List.of(
                new JournalLine(MERCHANT_PAYABLE, EntryDirection.DEBIT, refundAmount),
                new JournalLine(BUYER_CLEARING, EntryDirection.CREDIT, refundAmount));
        return new JournalEntry(entryId, tenantId, paymentId, "Refund reversal", lines, postedAt, 1);
    }
}
