/*
 *   Copyright (c) 2013-2022. LA Referencia / Red CLARA and others
 *
 *   This program is free software: you can redistribute it and/or modify
 *   it under the terms of the GNU Affero General Public License as published by
 *   the Free Software Foundation, either version 3 of the License, or
 *   (at your option) any later version.
 *
 *   This program is distributed in the hope that it will be useful,
 *   but WITHOUT ANY WARRANTY; without even the implied warranty of
 *   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *   GNU Affero General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 *   This file is part of LA Referencia software platform LRHarvester v4.x
 *   For any further information please contact Lautaro Matas <lmatas@gmail.com>
 */

package org.lareferencia.core.worker;

import org.lareferencia.core.domain.Network;
import org.lareferencia.core.domain.OAIBitstream;
import org.lareferencia.core.domain.OAIBitstreamId;
import org.lareferencia.core.domain.OAIBitstreamStatus;
import org.lareferencia.core.repository.jpa.OAIBitstreamRepository;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;

/** Walk a network's bitstreams in primary-key order, including when a worker changes their status. */
public class BitstreamPaginator implements IPaginator<OAIBitstream> {
    private static final Sort KEY_ORDER = Sort.by("id.identifier", "id.checksum");
    private final OAIBitstreamRepository repository;
    private final Network network;
    private final OAIBitstreamStatus status;
    private final boolean negateStatus;
    private int pageSize = 1000;
    private long totalRecords;
    private int pageNumber;
    private OAIBitstreamId lastKey;
    private Page<OAIBitstream> firstPage;

    public BitstreamPaginator(OAIBitstreamRepository repository, Network network, OAIBitstreamStatus status, boolean negateStatus) {
        this.repository = repository;
        this.network = network;
        this.status = status;
        this.negateStatus = negateStatus;
    }

    public BitstreamPaginator(OAIBitstreamRepository repository, Network network, OAIBitstreamStatus status) {
        this(repository, network, status, false);
    }

    public BitstreamPaginator(OAIBitstreamRepository repository, Network network) {
        this(repository, network, null, false);
    }

    public BitstreamPaginator() {
        this(null, null);
    }

    @Override
    public int getStartingPage() { return 1; }

    /** Count the initial result set once and reuse the records fetched for its first page. */
    private void loadFirstPage() {
        if (pageNumber != 0 || firstPage != null) return;
        var request = PageRequest.of(0, pageSize, KEY_ORDER);
        if (network == null) firstPage = Page.empty(request);
        else if (status == null) firstPage = repository.findByNetworkId(network.getId(), request);
        else firstPage = repository.findByNetworkIdAndStatus(network.getId(), status, negateStatus, request);
        totalRecords = firstPage.getTotalElements();
    }

    @Override
    public int getTotalPages() {
        loadFirstPage();
        return Math.toIntExact(totalRecords / pageSize + (totalRecords % pageSize == 0 ? 0 : 1));
    }

    @Override
    public Page<OAIBitstream> nextPage() {
        loadFirstPage();
        Page<OAIBitstream> page;
        if (firstPage != null) {
            page = firstPage;
            firstPage = null;
        } else if (lastKey == null) {
            return Page.empty();
        } else {
            var rows = repository.findAfterKey(network.getId(), status == null, status, negateStatus,
                    lastKey.getIdentifier(), lastKey.getChecksum(), PageRequest.of(0, pageSize));
            page = new PageImpl<>(rows, PageRequest.of(pageNumber, pageSize, KEY_ORDER), totalRecords);
        }
        pageNumber++;
        lastKey = page.isEmpty() ? null : page.getContent().get(page.getNumberOfElements() - 1).getId();
        return page;
    }

    @Override
    public void setPageSize(int size) {
        if (size <= 0) throw new IllegalArgumentException("Page size must be positive");
        pageSize = size;
        firstPage = null;
    }
}
