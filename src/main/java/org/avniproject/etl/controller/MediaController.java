package org.avniproject.etl.controller;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.websocket.server.PathParam;
import org.apache.log4j.Logger;
import org.avniproject.etl.dto.DownloadAllMediaRequest;
import org.avniproject.etl.dto.DownloadRequest;
import org.avniproject.etl.dto.MediaSearchRequest;
import org.avniproject.etl.repository.sql.Page;
import org.avniproject.etl.security.AuthenticationFilter;
import org.avniproject.etl.service.MediaService;
import org.avniproject.etl.service.NoMediaException;
import org.avniproject.etl.service.TooManyMediaException;
import org.springframework.util.StringUtils;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class MediaController {
    private final MediaService mediaService;

    MediaController(MediaService mediaService) {
        this.mediaService = mediaService;
    }

    private static final Logger log = Logger.getLogger(MediaController.class);

    @PreAuthorize("hasAnyAuthority('analytics_user')")
    @GetMapping("/media")
    public ResponseEntity list(HttpServletRequest request,
                                      @PathParam("size") int size,
                                      @PathParam("page") int page) {
        return search(request, new MediaSearchRequest(), size, page);
    }

    @PreAuthorize("hasAnyAuthority('analytics_user')")
    @PostMapping("/media/search")
    public ResponseEntity search(HttpServletRequest request,
                                 @RequestBody(required = false) MediaSearchRequest mediaSearchRequest,
                                 @PathParam("size") int size,
                                 @PathParam("page") int page) {
        try {
            MediaSearchRequest modifiedRequest = mediaSearchRequest;
            if (mediaSearchRequest == null)
                modifiedRequest = new MediaSearchRequest();
            return ResponseEntity.ok(mediaService.search(modifiedRequest, new Page(page, size)));
        } catch (Exception exception) {
            log.warn("Error processing request: ", exception);
            return ResponseEntity.badRequest().body("Could not search media");
        }
    }

    @PreAuthorize("hasAnyAuthority('analytics_user')")
    @PostMapping("/requestDownloadAll")
    public ResponseEntity downloadAllImages(HttpServletRequest request,
                                            @RequestBody(required = true) DownloadAllMediaRequest downloadAllMediaRequest) {
        try {
            String authToken = request.getHeader(AuthenticationFilter.AUTH_TOKEN_HEADER);
            String userName = StringUtils.hasLength(authToken) ? null : request.getHeader(AuthenticationFilter.USER_NAME_HEADER);
            mediaService.createDownloadRequest(downloadAllMediaRequest, authToken, userName);
            return ResponseEntity.ok().body("");
        } catch (TooManyMediaException exception) {
            return ResponseEntity.badRequest().body("TooManyMedia");
        } catch (NoMediaException exception) {
            return ResponseEntity.badRequest().body("NoMedia");
        } catch (Exception exception) {
            log.error("Error reading object: ", exception);
            return ResponseEntity.internalServerError().body("Could not request the download");
        }
    }
}
