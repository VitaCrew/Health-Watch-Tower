const repository = 'https://github.com/VitaCrew/Super-Planet/blob/main/';
const intake = `${repository}docs/generic-event-ingestion.md`;

export const lifeRoutes = {
  adapter: { label: 'Example adapter', url: `${repository}example/google-calendar.md`, action: 'Open adapter setup' },
  collector: { label: 'External collector', url: `${intake}#connect-a-background-runtime`, action: 'Connect a collector' },
  events: { label: 'Event or sensor feed', url: `${intake}#connect-an-external-adapter`, action: 'Set up event intake' },
  export: { label: 'File export', url: `${intake}#submit-agent-normalized-source-records`, action: 'Set up a file import' },
  custom: { label: 'Needs research', url: `${intake}#connect-an-external-adapter`, action: 'See the intake contract' },
};

export const lifeSourceGroups = [
  {
    title: 'Apps',
    sources: [
      ['Google Calendar', 'adapter', ['Scheduled events'], 'Authorize calendar read access and use the example adapter to import and verify one appointment.', 'https://developers.google.com/workspace/calendar/api/auth'],
      ['Microsoft Outlook', 'collector', ['Calendar events'], 'Use an external collector with Microsoft Graph calendar permissions.', 'https://learn.microsoft.com/en-us/graph/outlook-calendar-concept-overview'],
      ['Gmail', 'collector', ['Confirmations', 'Receipts'], 'Have an authorized Gmail collector extract the selected fields from relevant messages.', 'https://developers.google.com/workspace/gmail/api/guides'],
      ['Google Sheets', 'collector', ['Selected rows', 'Tracked measurements'], 'Read an authorized range through the Sheets API or normalize an exported CSV in your collector.', 'https://developers.google.com/workspace/sheets/api/guides/concepts'],
      ['Notion', 'collector', ['Tasks', 'Selected pages'], 'Share the relevant pages or data sources with a Notion integration and map the fields you use.', 'https://developers.notion.com/reference/intro'],
      ['Slack', 'events', ['Workspace events'], 'Subscribe to the workspace events your Slack app can access and forward them through an external collector.', 'https://docs.slack.dev/apis/events-api/'],
      ['GitHub', 'events', ['Issue activity', 'Pull request activity'], 'Subscribe to repository webhook events and forward them with stable delivery IDs.', 'https://docs.github.com/en/webhooks/about-webhooks'],
    ],
  },
  {
    title: 'Devices and smart home',
    sources: [
      ['Apple Watch / Apple Health', 'collector', ['Steps', 'Workouts', 'Sleep', 'Heart rate'], 'Use an authorized iOS HealthKit collector or normalize an Apple Health export for historical data.', 'https://developer.apple.com/documentation/healthkit'],
      ['Galaxy Watch / Samsung Health', 'collector', ['Steps', 'Workouts', 'Sleep', 'Heart rate'], 'Use an Android Health Connect collector and allow only the types Samsung Health shares.', 'https://developer.android.com/health-and-fitness/health-connect/data-types'],
      ['Pixel Watch / Fitbit', 'collector', ['Daily activity', 'Workouts', 'Sleep', 'Heart rate'], 'Read measurements synced to Google Health with a scoped OAuth grant.', 'https://developers.google.com/health/about'],
      ['Garmin Connect', 'collector', ['Activities', 'Daily wellness'], 'Use the Garmin API route available to your account and select the available activity or wellness fields.', 'https://developer.garmin.com/gc-developer-program/personal/personal-faq'],
      ['Oura', 'collector', ['Sleep', 'Readiness', 'Activity'], 'Use the Oura API with the account grant for the selected data.', 'https://cloud.ouraring.com/v2/docs'],
      ['WHOOP', 'collector', ['Sleep', 'Recovery', 'Workouts'], 'Use a WHOOP OAuth collector with the matching read scopes.', 'https://developer.whoop.com/'],
      ['Withings', 'collector', ['Weight', 'Body measurements', 'Activity'], 'Use authorized Withings API measurements and preserve units and timestamps.', 'https://developer.withings.com/'],
      ['Home Assistant', 'events', ['Device state changes', 'Sensor readings'], 'Have an automation or external adapter send selected state changes as events and numeric samples as time series.', 'https://www.home-assistant.io/integrations/rest_command/'],
      ['Samsung SmartThings', 'events', ['Device state changes', 'Sensor readings'], 'Set up an authorized SmartThings integration and forward events for the compatible devices you select.', 'https://developer.smartthings.com/docs/api/public'],
      ['Google Home', 'events', ['Supported device state changes'], 'Use a collector built with Google Home APIs and authorized device traits.', 'https://developers.home.google.com/apis/android'],
      ['Google Nest', 'events', ['Supported device events'], 'Connect supported Nest devices to Home Assistant, then forward the events that are available to that integration.', 'https://www.home-assistant.io/integrations/nest/'],
      ['Philips Hue', 'events', ['Lighting state changes', 'Compatible sensor events'], 'Use the Hue integration in Home Assistant and forward the chosen entity changes.', 'https://www.home-assistant.io/integrations/hue/'],
      ['MQTT devices and sensors', 'events', ['Sensor measurements', 'Device state changes'], 'Consume the chosen topics in your external adapter. Map them to registered event or series types and submit authenticated HTTP requests.'],
    ],
  },
  {
    title: 'Streaming and media',
    sources: [
      ['Spotify', 'export', ['Music listening', 'Podcast listening'], 'Request your Spotify streaming history JSON and normalize the selected plays with their timestamps.', 'https://support.spotify.com/uk/article/understanding-your-data/'],
      ['YouTube', 'export', ['Watch history', 'Search history'], 'Export the available YouTube activity through Google Takeout and map the entries you want to keep.', 'https://support.google.com/accounts/answer/3024190'],
      ['Netflix', 'export', ['Profile viewing activity'], 'Download your profile’s viewing activity CSV and preserve the date granularity in the export.', 'https://help.netflix.com/en/node/101917'],
      ['Twitch', 'events', ['Channel went live or offline', 'Authorized channel activity'], 'Use an EventSub subscription for a channel you can access and forward verified notifications through your collector.', 'https://dev.twitch.tv/docs/eventsub/'],
    ],
  },
].map(({ title, sources }) => ({
  title,
  sources: sources.map(([name, route, events, instructions, providerGuide]) => ({ name, route, events, instructions, providerGuide })),
}));

export const lifeConnectionGuide = `${repository}docs/first-record.md#authorize-one-client`;
