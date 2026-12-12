package org.lareferencia.core.service.management;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.domain.OAIBitstream;
import org.lareferencia.core.domain.OAIBitstreamId;
import org.lareferencia.core.domain.OAIBitstreamStatus;
import org.lareferencia.core.repository.jpa.OAIBitstreamRepository;
import org.lareferencia.core.worker.BitstreamPaginator;
import org.springframework.data.jpa.repository.support.JpaRepositoryFactory;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.transaction.annotation.Transactional;
import static org.junit.jupiter.api.Assertions.*;

@SpringJUnitConfig(SnapshotIndexingServiceIntegrationTest.Config.class)
@EnabledIfSystemProperty(named = "indexing.test.jdbc-url", matches = ".+")
class BitstreamPaginationIntegrationTest {
    @PersistenceContext EntityManager em;

    @Test @Transactional
    void processesEveryFileOnceEvenWhenEarlierFilesLeaveTheStatusFilter() {
        var network = new Network();
        network.setAcronym("FILES");
        network.setName("Bitstream pagination");
        network.setInstitutionName("Fixture");
        em.persist(network);
        for (int i = 0; i <= 1000; i++) {
            var file = new OAIBitstream();
            // The page boundary splits two checksums of the same record.
            file.setId(new OAIBitstreamId(network, "record", String.format("%04d", i)));
            file.setType("ORIGINAL");
            file.setFilename("file.pdf");
            file.setSid(i);
            file.setUrl("https://example.org/file");
            file.setMime("application/pdf");
            em.persist(file);
        }
        em.flush();
        var repository = new JpaRepositoryFactory(em).getRepository(OAIBitstreamRepository.class);
        var filtered = new BitstreamPaginator(repository, network, OAIBitstreamStatus.NEW);
        assertEquals(2, filtered.getTotalPages());
        var first = filtered.nextPage();
        assertEquals(1000, first.getNumberOfElements());
        first.forEach(file -> file.setStatus(OAIBitstreamStatus.DOWNLOADED));
        em.flush();
        assertEquals("1000", filtered.nextPage().getContent().get(0).getId().getChecksum());
        assertTrue(filtered.nextPage().isEmpty());

        var all = new BitstreamPaginator(repository, network);
        all.setPageSize(600);
        assertEquals(2, all.getTotalPages());
        assertEquals(600, all.nextPage().getNumberOfElements());
        var last = all.nextPage();
        assertEquals(401, last.getNumberOfElements());
        assertEquals("0600", last.getContent().get(0).getId().getChecksum());
        assertTrue(all.nextPage().isEmpty());
    }
}
