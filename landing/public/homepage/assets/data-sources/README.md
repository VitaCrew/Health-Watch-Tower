# App and device sources

The landing page lists examples of data sources. Super Planet's [Google Calendar example](https://github.com/VitaCrew/Super-Planet/blob/main/example/google-calendar.md) provides an adapter. Other entries describe ways an external collector can obtain data, with the relevant account or device permissions, and [submit normalized records](https://github.com/VitaCrew/Super-Planet/blob/main/docs/generic-event-ingestion.md). For file exports, parse and map the provider's format before submitting the records.

The icons are official app artwork. Google Calendar, Galaxy Watch8, SmartThings, Google Home, Spotify, YouTube, Netflix and Twitch reuse the [orbit assets](../orbit/README.md). Other sources are linked below.

| App or device | Artwork | Data source |
| --- | --- | --- |
| Apple Watch | [App Store](https://apps.apple.com/us/app/watch/id1069511734) | [HealthKit](https://developer.apple.com/documentation/healthkit) |
| Microsoft Outlook | [Google Play](https://play.google.com/store/apps/details?id=com.microsoft.office.outlook) | [Microsoft Graph](https://learn.microsoft.com/en-us/graph/outlook-calendar-concept-overview) |
| Gmail | [Google Play](https://play.google.com/store/apps/details?id=com.google.android.gm) | [Gmail API](https://developers.google.com/workspace/gmail/api/guides) |
| Google Sheets | [Google Play](https://play.google.com/store/apps/details?id=com.google.android.apps.docs.editors.sheets) | [Sheets API](https://developers.google.com/workspace/sheets/api/guides/concepts) |
| Notion | [Google Play](https://play.google.com/store/apps/details?id=notion.id) | [Notion API](https://developers.notion.com/reference/intro) |
| Slack | [Google Play](https://play.google.com/store/apps/details?id=com.Slack) | [Events API](https://docs.slack.dev/apis/events-api/) |
| GitHub | [Google Play](https://play.google.com/store/apps/details?id=com.github.android) | [Webhooks](https://docs.github.com/en/webhooks/about-webhooks) |
| Samsung Health | [Google Play](https://play.google.com/store/apps/details?id=com.sec.android.app.shealth) | [Health Connect](https://developer.android.com/health-and-fitness/health-connect) |
| Google Pixel Watch | [Google Play](https://play.google.com/store/apps/details?id=com.google.android.apps.wear.companion) | [Google Health API](https://developers.google.com/health/about) |
| Fitbit | [Google Play](https://play.google.com/store/apps/details?id=com.fitbit.FitbitMobile) | [Google Health API](https://developers.google.com/health/about) |
| Garmin Connect | [Google Play](https://play.google.com/store/apps/details?id=com.garmin.android.apps.connectmobile) | [Garmin Personal API](https://developer.garmin.com/gc-developer-program/personal/personal-faq) |
| Oura | [Google Play](https://play.google.com/store/apps/details?id=com.ouraring.oura) | [Oura API](https://cloud.ouraring.com/v2/docs) |
| WHOOP | [Google Play](https://play.google.com/store/apps/details?id=com.whoop.android) | [WHOOP API](https://developer.whoop.com/) |
| Withings | [Google Play](https://play.google.com/store/apps/details?id=com.withings.wiscale2) | [Withings API](https://developer.withings.com/) |
| Home Assistant | [Home Assistant Brands](https://brands.home-assistant.io/_/homeassistant/icon.png) | [RESTful command](https://www.home-assistant.io/integrations/rest_command/) |
| Philips Hue | [Google Play](https://play.google.com/store/apps/details?id=com.philips.lighting.hue2) | [Home Assistant integration](https://www.home-assistant.io/integrations/hue/) |
| Google Nest | [Google Play](https://play.google.com/store/apps/details?id=com.nest.android) | [Home Assistant integration](https://www.home-assistant.io/integrations/nest/) |

For the reused artwork, the source routes are [Galaxy Watch via Health Connect](https://developer.android.com/health-and-fitness/health-connect), [SmartThings API](https://developer.smartthings.com/docs/api/public), [Google Home APIs](https://developers.home.google.com/apis/android), [Spotify exports](https://support.spotify.com/uk/article/understanding-your-data/), [YouTube via Google Takeout](https://support.google.com/accounts/answer/3024190), [Netflix viewing activity CSV](https://help.netflix.com/en/node/101917), and [Twitch EventSub](https://dev.twitch.tv/docs/eventsub/).
