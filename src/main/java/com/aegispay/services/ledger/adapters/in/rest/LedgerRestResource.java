package com.aegispay.services.ledger.adapters.in.rest;

import com.aegispay.contract.ledger.v1.api.LedgerApi;
import com.aegispay.sdk.ext.runtime.WithRequestContext;
import com.aegispay.services.ledger.application.LedgerService;
import com.aegispay.services.ledger.domain.LedgerAccount;
import io.smallrye.common.annotation.RunOnVirtualThread;
import jakarta.annotation.security.RolesAllowed;
import jakarta.inject.Inject;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.EntityTag;
import jakarta.ws.rs.core.Response;

@Path("/v1/ledger/accounts/{accountId}")
@RolesAllowed("ledger:read")
@WithRequestContext
@RunOnVirtualThread
public class LedgerRestResource implements LedgerApi {

    private final LedgerService ledgerService;
    private final LedgerContractMapper mapper;

    @Inject
    public LedgerRestResource(LedgerService ledgerService, LedgerContractMapper mapper) {
        this.ledgerService = ledgerService;
        this.mapper = mapper;
    }

    @Override
    public Response getAccountBalance(String accountId, String ifNoneMatch) {
        LedgerAccount account = ledgerService.getAccountBalance(accountId);
        EntityTag etag = new EntityTag("v" + account.version());
        if (ifNoneMatch != null && !ifNoneMatch.isBlank()) {
            try {
                if (etag.equals(EntityTag.valueOf(ifNoneMatch.trim()))) {
                    return Response.notModified(etag).build();
                }
            } catch (IllegalArgumentException ignored) {
                if (etag.getValue().equals(ifNoneMatch.trim())) {
                    return Response.notModified(etag).build();
                }
            }
        }
        return Response.ok(mapper.toBalanceResponse(account))
                .tag(etag)
                .build();
    }

    @Override
    public Response listJournalEntries(String accountId, String cursor, Integer limit) {
        int pageSize = limit == null ? 25 : limit;
        var journalEntryPage = ledgerService.listEntries(accountId, cursor, pageSize);
        return Response.ok(mapper.toPageResponse(journalEntryPage)).build();
    }
}
