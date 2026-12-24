package org.avniproject.etl.service;

import org.avniproject.etl.dto.DownloadAllMediaRequest;
import org.avniproject.etl.dto.DownloadRequest;
import org.avniproject.etl.dto.ImageData;
import org.avniproject.etl.dto.MediaSearchRequest;
import org.avniproject.etl.repository.AddressRepository;
import org.avniproject.etl.repository.MediaTableRepository;
import org.avniproject.etl.repository.sql.Page;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.HttpEntity;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.RestTemplate;

import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class MediaServiceTest {
    private static final String MEDIA_URL = "http://media.test/requestDownload";

    private MediaTableRepository mediaTableRepository;
    private AddressRepository addressRepository;
    private RestTemplate restTemplate;
    private MediaService mediaService;

    @BeforeEach
    void setUp() {
        mediaTableRepository = mock(MediaTableRepository.class);
        addressRepository = mock(AddressRepository.class);
        restTemplate = mock(RestTemplate.class);
        mediaService = new MediaService(mediaTableRepository, addressRepository, restTemplate);
        ReflectionTestUtils.setField(mediaService, "mediaServerDownloadRequestURL", MEDIA_URL);
        when(addressRepository.doAllAddressLevelTypeNamesExist(any())).thenReturn(true);
    }

    private DownloadAllMediaRequest downloadRequest() {
        return new DownloadAllMediaRequest(new MediaSearchRequest(), "someone", "desc", Collections.emptyList());
    }

    private List<ImageData> images(int count) {
        List<ImageData> list = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            list.add(new ImageData("uuid" + i, null, null, null, "url" + i, null, null, null, null, null, null, null, null, null));
        }
        return list;
    }

    @SuppressWarnings("unchecked")
    private HttpEntity<DownloadRequest> capturePostedEntity() {
        ArgumentCaptor<HttpEntity<DownloadRequest>> captor = ArgumentCaptor.forClass(HttpEntity.class);
        verify(restTemplate).postForLocation(anyString(), captor.capture());
        return captor.getValue();
    }

    @Test
    void sendsAuthTokenAndJsonContentTypeOnThePost() {
        when(mediaTableRepository.getImageData(any(), any(Page.class))).thenReturn(images(40));

        mediaService.createDownloadRequest(downloadRequest(), "token-123", null);

        HttpEntity<DownloadRequest> entity = capturePostedEntity();
        assertEquals("token-123", entity.getHeaders().getFirst("AUTH-TOKEN"));
        assertNull(entity.getHeaders().getFirst("USER-NAME"));
        assertEquals(MediaType.APPLICATION_JSON, entity.getHeaders().getContentType());
        assertNull(entity.getHeaders().getFirst("ORGANISATION-UUID"));
        assertEquals(40, entity.getBody().data().size());
    }

    @Test
    void sendsUserNameHeaderWhenThereIsNoToken() {
        when(mediaTableRepository.getImageData(any(), any(Page.class))).thenReturn(images(1));

        mediaService.createDownloadRequest(downloadRequest(), null, "local-user");

        HttpEntity<DownloadRequest> entity = capturePostedEntity();
        assertEquals("local-user", entity.getHeaders().getFirst("USER-NAME"));
        assertNull(entity.getHeaders().getFirst("AUTH-TOKEN"));
    }

    @Test
    void refusesMoreThanOneThousandAndPostsNothing() {
        when(mediaTableRepository.getImageData(any(), any(Page.class))).thenReturn(images(1001));

        assertThrows(TooManyMediaException.class, () -> mediaService.createDownloadRequest(downloadRequest(), "token-123", null));

        verify(restTemplate, never()).postForLocation(anyString(), any());
        verify(restTemplate, never()).postForLocation(any(URI.class), any());
    }

    @Test
    void refusesAnEmptyResultAndPostsNothing() {
        when(mediaTableRepository.getImageData(any(), any(Page.class))).thenReturn(images(0));

        assertThrows(NoMediaException.class, () -> mediaService.createDownloadRequest(downloadRequest(), "token-123", null));

        verify(restTemplate, never()).postForLocation(anyString(), any());
        verify(restTemplate, never()).postForLocation(any(URI.class), any());
    }

    @Test
    void postsWhenThereAreExactlyOneThousand() {
        when(mediaTableRepository.getImageData(any(), any(Page.class))).thenReturn(images(1000));

        mediaService.createDownloadRequest(downloadRequest(), "token-123", null);

        assertEquals(1000, capturePostedEntity().getBody().data().size());
    }

    @Test
    void asksTheRepositoryForOneMoreThanTheLimit() {
        when(mediaTableRepository.getImageData(any(), any(Page.class))).thenReturn(images(1));

        mediaService.createDownloadRequest(downloadRequest(), "token-123", null);

        ArgumentCaptor<Page> pageCaptor = ArgumentCaptor.forClass(Page.class);
        verify(mediaTableRepository).getImageData(any(), pageCaptor.capture());
        assertEquals(1001, pageCaptor.getValue().limit());
    }

    @Test
    void refusesAnUnknownAddressLevelBeforeSearching() {
        when(addressRepository.doAllAddressLevelTypeNamesExist(any())).thenReturn(false);

        assertThrows(IllegalArgumentException.class, () -> mediaService.search(new MediaSearchRequest(), new Page(0, 10)));
        assertThrows(IllegalArgumentException.class, () -> mediaService.createDownloadRequest(downloadRequest(), "token-123", null));

        verifyNoInteractions(mediaTableRepository);
    }
}
