package com.aegispay.services.ledger;

import com.aegispay.sdk.testing.AegisArchRules;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

class LedgerArchitectureTest {

    @Test
    void enforcesHexagonalAndSdkBoundaries() {
        var classes = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("com.aegispay.services.ledger");

        AegisArchRules.domainMustBeFrameworkFree("com.aegispay.services.ledger.domain..").check(classes);
        AegisArchRules.noRawMongoCollectionOutsidePersistenceSdk().check(classes);
        AegisArchRules.noThreadLocalInServices().check(classes);
        AegisArchRules.noStdoutOrStderrLogging().check(classes);
    }
}
