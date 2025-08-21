using System;
using System.Collections.Generic;
using System.Net.Http;
using System.Threading.Tasks;

public class SmsService
{
    private const string ApiUrl = "http://sms.sslwireless.com/pushapi/dynamic/server.php";
    private const string User = "RHD";
    private const string Pass = "68w>7D05";
    private const string Sid = "RHDMASK";

    public async Task<string> SendSmsAsync(string phoneNumber, string message)
    {
        try
        {
            // Ensure the phone number starts with the country code "88"
            if (!phoneNumber.StartsWith("88"))
            {
                phoneNumber = "88" + phoneNumber;
            }

            // Build query parameters
            var queryParams = new Dictionary<string, string>
            {
                { "user", User },
                { "pass", Pass },
                { "sid", Sid },
                { "sms", message },
                { "msisdn", phoneNumber },
                { "csmsid", Guid.NewGuid().ToString() } // Generate a unique ID for tracking
            };

            // Prepare HTTP client
            using (var client = new HttpClient())
            {
                var requestUri = $"{ApiUrl}?{new FormUrlEncodedContent(queryParams).ReadAsStringAsync().Result}";
                var response = await client.GetAsync(requestUri);

                // Check response
                if (!response.IsSuccessStatusCode)
                {
                    throw new Exception($"HTTP Error: {response.StatusCode}");
                }

                var responseContent = await response.Content.ReadAsStringAsync();
                Console.WriteLine($"Response Content: {responseContent}");
                return responseContent;
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error: {ex.Message}");
            return null;
        }
    }

    public async Task<string> SendBulkSmsAsync(List<(string Phone, string Message)> recipients)
    {
        try
        {
            var smsParams = new List<string>();

            for (int i = 0; i < recipients.Count; i++)
            {
                var phone = recipients[i].Phone.StartsWith("88") ? recipients[i].Phone : "88" + recipients[i].Phone;
                var message = Uri.EscapeDataString(recipients[i].Message);
                var csmsid = Guid.NewGuid().ToString(); // Unique ID for tracking

                smsParams.Add($"sms[{i}][0]={phone}&sms[{i}][1]={message}&sms[{i}][2]={csmsid}");
            }

            var finalParam = $"user={User}&pass={Pass}&{string.Join("&", smsParams)}&sid={Sid}";

            using (var client = new HttpClient())
            {
                var response = await client.PostAsync(ApiUrl, new StringContent(finalParam));
                if (!response.IsSuccessStatusCode)
                {
                    throw new Exception($"HTTP Error: {response.StatusCode}");
                }

                var responseContent = await response.Content.ReadAsStringAsync();
                Console.WriteLine($"Response Content: {responseContent}");
                return responseContent;
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error: {ex.Message}");
            return null;
        }
    }
}
