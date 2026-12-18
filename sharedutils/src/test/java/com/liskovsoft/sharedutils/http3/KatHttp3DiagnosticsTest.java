package com.liskovsoft.sharedutils.http3;

import dev.kathttp3.KatHttp3Exception;
import dev.kathttp3.KatHttp3TimeoutPhase;
import org.junit.Test;

import java.io.IOException;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class KatHttp3DiagnosticsTest {
    @Test
    public void processSessionIdIsStableWithinProcess() {
        String first = KatHttp3Diagnostics.processSessionId();
        String second = KatHttp3Diagnostics.processSessionId();

        assertEquals(first, second);
        assertEquals(8, first.length());
    }

    @Test
    public void browsePresenterMarkersAppearInEventSnapshot() {
        int sectionId = 7351;
        KatHttp3Diagnostics.recordBrowsePresenterSectionFocused(sectionId);
        KatHttp3Diagnostics.recordBrowsePresenterRowsLoadRequested(sectionId, false);
        KatHttp3Diagnostics.recordBrowsePresenterRowsObservableSubscribed(sectionId);

        List<String> events = KatHttp3Diagnostics.snapshot();
        assertTrue(events.get(0).contains("row Observable subscribe called (sectionId=" + sectionId + ")"));
        assertTrue(events.get(1).contains("row load requested (sectionId=" + sectionId + ", authOnly=false)"));
        assertTrue(events.get(2).contains("section focus callback (sectionId=" + sectionId + ")"));
    }

    @Test
    public void callFactoryEntryCountIncrements() {
        long before = KatHttp3Diagnostics.browseCallFactoryEntryCount();
        KatHttp3Diagnostics.recordCallFactoryEntry("www.youtube.com");

        assertEquals(before + 1, KatHttp3Diagnostics.browseCallFactoryEntryCount());
    }

    @Test
    public void failureDescriptionPreservesTimeoutPhaseWithoutExposingMessages() {
        Throwable wrapped = new IOException("sensitive request detail",
                new KatHttp3Exception.Timeout(KatHttp3TimeoutPhase.Connect));

        assertEquals("Timeout(Connect)", KatHttp3Diagnostics.describeFailure(wrapped));
        assertEquals("NetworkLost", KatHttp3Diagnostics.describeFailure(new KatHttp3Exception.NetworkLost()));
        assertEquals("unknown", KatHttp3Diagnostics.describeFailure(null));
    }
}
