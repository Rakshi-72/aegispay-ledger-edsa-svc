package com.aegispay.services.ledger.adapters.in.rest;

import com.aegispay.contract.ledger.v1.model.AccountBalanceResponse;
import com.aegispay.contract.ledger.v1.model.JournalEntryDto;
import com.aegispay.contract.ledger.v1.model.JournalEntryPageResponse;
import com.aegispay.contract.ledger.v1.model.JournalLineDto;
import com.aegispay.contract.ledger.v1.model.LedgerMoneyDto;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.persistence.mongo.CursorCodec.CursorPage;
import com.aegispay.services.ledger.domain.EntryDirection;
import com.aegispay.services.ledger.domain.JournalEntry;
import com.aegispay.services.ledger.domain.JournalLine;
import com.aegispay.services.ledger.domain.LedgerAccount;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.mapstruct.Mapper;
import org.mapstruct.MappingConstants;

@Mapper(componentModel = MappingConstants.ComponentModel.CDI)
public interface LedgerContractMapper {

    default LedgerMoneyDto toDtoMoney(Money money) {
        if (money == null) {
            return null;
        }
        return LedgerMoneyDto.builder()
                .amount(money.amount().toPlainString())
                .currency(money.currency().getCurrencyCode())
                .build();
    }

    default OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    com.aegispay.contract.ledger.v1.model.EntryDirection toDtoDirection(EntryDirection direction);

    JournalLineDto toDtoLine(JournalLine line);

    JournalEntryDto toDtoEntry(JournalEntry entry);

    AccountBalanceResponse toBalanceResponse(LedgerAccount account);

    default JournalEntryPageResponse toPageResponse(CursorPage<JournalEntry> page) {
        return JournalEntryPageResponse.builder()
                .items(page.items().stream().map(this::toDtoEntry).toList())
                .nextCursor(page.nextCursor())
                .hasMore(page.hasMore())
                .build();
    }
}
