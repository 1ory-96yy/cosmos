using Microsoft.Azure.Cosmos;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading.Tasks;

class Program
{
    static async Task Main()
    {
        var endpoint = Environment.GetEnvironmentVariable("") ?? throw new Exception("");
        var key = Environment.GetEnvironmentVariable("") ?? throw new Exception("");
        var client = new CosmosClient(endpoint, key);

        await Task1_Weather(client);
        await Task2_CafeMenu(client);
        await Task3_Games(client);
    }

    // --- Task1: Weather ---
    static async Task Task1_Weather(CosmosClient client)
    {
        var db = await client.CreateDatabaseIfNotExistsAsync("WeatherDB");
        var container = await db.Database.CreateContainerIfNotExistsAsync(
            id: "Cities",
            partitionKeyPath: "/cityId",
            throughput:400);

        var items = new[]
        {
            new { id = Guid.NewGuid().ToString(), cityId = "kyiv", city = "Kyiv", temperature =27, humidity =60, observationDate = DateTime.UtcNow.ToString("o") },
            new { id = Guid.NewGuid().ToString(), cityId = "lviv", city = "Lviv", temperature =22, humidity =55, observationDate = DateTime.UtcNow.ToString("o") },
            new { id = Guid.NewGuid().ToString(), cityId = "odesa", city = "Odesa", temperature =29, humidity =70, observationDate = DateTime.UtcNow.ToString("o") },
        };

        foreach (var it in items)
            await container.Container.UpsertItemAsync(it, new PartitionKey(it.cityId));
        var todayStart = DateTime.UtcNow.Date.ToString("o");
        var tomorrowStart = DateTime.UtcNow.Date.AddDays(1).ToString("o");

        var sql = "SELECT c.city, c.temperature, c.observationDate FROM c WHERE c.temperature > @temp AND c.observationDate >= @start AND c.observationDate < @end";
        var q = new QueryDefinition(sql)
            .WithParameter("@temp",25)
            .WithParameter("@start", todayStart)
            .WithParameter("@end", tomorrowStart);

        var iter = container.Container.GetItemQueryIterator<dynamic>(q);
        Console.WriteLine("Weather: cities with temp >25 today:");
        while (iter.HasMoreResults)
        {
            foreach (var r in await iter.ReadNextAsync())
                Console.WriteLine(r);
        }
    }

    // --- Task2: Cafe Menu ---
    static async Task Task2_CafeMenu(CosmosClient client)
    {
        var db = await client.CreateDatabaseIfNotExistsAsync("CafeDB");
        var container = await db.Database.CreateContainerIfNotExistsAsync(
            id: "MenuItems",
            partitionKeyPath: "/itemId",
            throughput:400);

        var items = new[]
        {
            new { id = Guid.NewGuid().ToString(), itemId = "coffee1", name = "Latte", category = "Напої", price =3.5, ingredients = new[] { "espresso", "milk" } },
            new { id = Guid.NewGuid().ToString(), itemId = "tea1", name = "Green Tea", category = "Напої", price =2.0, ingredients = new[] { "tea leaves", "water" } },
            new { id = Guid.NewGuid().ToString(), itemId = "sand1", name = "Sandwich", category = "Їжа", price =6.0, ingredients = new[] { "bread", "cheese" } },
        };
        foreach (var it in items)
            await container.Container.UpsertItemAsync(it, new PartitionKey(it.itemId));

        var sql = "SELECT c.name, c.price FROM c WHERE c.category = @cat AND c.price < @max";
        var q = new QueryDefinition(sql)
            .WithParameter("@cat", "Напої")
            .WithParameter("@max",5);

        var iter = container.Container.GetItemQueryIterator<dynamic>(q);
        Console.WriteLine("Cafe: drinks with price <5:");
        while (iter.HasMoreResults)
        {
            foreach (var r in await iter.ReadNextAsync())
                Console.WriteLine(r);
        }
    }
    // --- Task3: Games ---
    static async Task Task3_Games(CosmosClient client)
    {
        var db = await client.CreateDatabaseIfNotExistsAsync("GamingDB");
        var container = await db.Database.CreateContainerIfNotExistsAsync(
            id: "Games",
            partitionKeyPath: "/gameId",
            throughput:400);

        var items = new[]
        {
            new { id = Guid.NewGuid().ToString(), gameId = "g1", title = "Sword Saga", genre = "RPG", releaseYear =2022, rating =4.5 },
            new { id = Guid.NewGuid().ToString(), gameId = "g2", title = "Space Racer", genre = "Racing", releaseYear =2019, rating =3.8 },
            new { id = Guid.NewGuid().ToString(), gameId = "g3", title = "Old Quest", genre = "RPG", releaseYear =2018, rating =2.5 },
        };

        foreach (var it in items)
            await container.Container.UpsertItemAsync(it, new PartitionKey(it.gameId));


        var sql = "SELECT c.title, c.releaseYear FROM c WHERE c.genre = @genre AND c.releaseYear > @year";
        var q = new QueryDefinition(sql)
            .WithParameter("@genre", "RPG")
            .WithParameter("@year",2020);

        var iter = container.Container.GetItemQueryIterator<dynamic>(q);
        Console.WriteLine("Games: RPG released after2020:");
        while (iter.HasMoreResults)
        {
            foreach (var r in await iter.ReadNextAsync())
                Console.WriteLine(r);
        }


        var sqlLow = "SELECT c.id, c.gameId FROM c WHERE c.rating < @r";
        var qLow = new QueryDefinition(sqlLow).WithParameter("@r",3);
        var iterLow = container.Container.GetItemQueryIterator<dynamic>(qLow);

        var toDelete = new List<(string id, string pk)>();
        while (iterLow.HasMoreResults)
        {
            foreach (var r in await iterLow.ReadNextAsync())
                toDelete.Add((id: (string)r.id, pk: (string)r.gameId));
        }

        foreach (var d in toDelete)
        {
            await container.Container.DeleteItemAsync<dynamic>(d.id, new PartitionKey(d.pk));
            Console.WriteLine($"Deleted game id={d.id} pk={d.pk}");
        }
    }
}