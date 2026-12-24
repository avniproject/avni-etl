package org.avniproject.etl.controller;

import org.avniproject.etl.dto.DownloadAllMediaRequest;
import org.avniproject.etl.dto.MediaSearchRequest;
import org.avniproject.etl.service.MediaService;
import org.avniproject.etl.service.NoMediaException;
import org.avniproject.etl.service.TooManyMediaException;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletRequest;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MediaControllerTest {
    private final MediaService mediaService = mock(MediaService.class);
    private final MediaController controller = new MediaController(mediaService);

    @Test
    public void searchFailureAnswersWithAGeneralMessage() {
        when(mediaService.search(any(), any())).thenThrow(new RuntimeException("ERROR: relation secret"));

        assertAnswer(400, "Could not search media", controller.search(new MockHttpServletRequest(), new MediaSearchRequest(), 10, 0));
    }

    @Test
    public void downloadFailureAnswersWithAGeneralMessage() {
        doThrow(new RuntimeException("ERROR: relation secret")).when(mediaService).createDownloadRequest(any(), any(), any());

        assertAnswer(500, "Could not request the download", requestDownload());
    }

    @Test
    public void downloadOfTooManyMediaKeepsItsMessage() {
        doThrow(new TooManyMediaException()).when(mediaService).createDownloadRequest(any(), any(), any());

        assertAnswer(400, "TooManyMedia", requestDownload());
    }

    @Test
    public void downloadOfNoMediaKeepsItsMessage() {
        doThrow(new NoMediaException()).when(mediaService).createDownloadRequest(any(), any(), any());

        assertAnswer(400, "NoMedia", requestDownload());
    }

    private ResponseEntity<?> requestDownload() {
        return controller.downloadAllImages(new MockHttpServletRequest(), new DownloadAllMediaRequest(new MediaSearchRequest(), "someone", "desc", List.of()));
    }

    private static void assertAnswer(int status, String body, ResponseEntity<?> answer) {
        assertEquals(status, answer.getStatusCode().value());
        assertEquals(body, answer.getBody());
    }
}
