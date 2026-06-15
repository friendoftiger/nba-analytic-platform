'use strict';
const http = require('http');
const express = require('express');
const app = express();
const mustache = require('mustache');
const filesystem = require('fs');
require('dotenv').config();
const port = Number(process.argv[2]) || Number(process.env.PORT) || 3042;
const hbase = require('hbase');

const hbaseUrl = process.argv[3] || process.env.HBASE_REST_URL;
const useLocalCsv = !hbaseUrl || hbaseUrl === 'local';

var hclient;
if (!useLocalCsv) {
    const url = new URL(hbaseUrl);
    // Configure HBase client
    hclient = hbase({
        host: url.hostname,
        path: url.pathname ?? '/',
        port: url.port ?? (url.protocol === 'http:' ? 80 : 443),
        protocol: url.protocol.slice(0, -1),
        encoding: 'utf8',
        auth: process.env.HBASE_AUTH,
    });
}

// Helper function to convert counters
function counterToNumber(c) {
    return Number(Buffer.from(c, 'latin1').readBigInt64BE());
}

// Helper function to map HBase row data to an object
function rowToMap(row) {
    var stats = {};
    row.forEach(function (item) {
        const [family, qualifier] = item['column'].split(':');
        stats[`${family}:${qualifier}`] = item['$'].toString('utf-8');
    });
    return stats;
}

app.use(express.static('public'));

const statColumns = [
    'total_games',
    'total_minutes',
    'total_points',
    'total_rebounds',
    'total_assists',
    'total_steals',
    'total_blocks',
    'total_field_goals',
    'total_field_goals_attempted',
    'total_3_point_goals',
    'total_3_point_goals_attempted',
    'total_free_throws',
    'total_free_throws_attempted',
    'total_plus_minus',
];

function parseCsv(filePath) {
    const [headerLine, ...lines] = filesystem.readFileSync(filePath, 'utf8').trim().split(/\r?\n/);
    const headers = headerLine.split(',');

    return lines.map(function (line) {
        const values = line.split(',');
        return headers.reduce(function (row, header, index) {
            row[header] = values[index];
            return row;
        }, {});
    });
}

function loadLocalStats() {
    const statsByPlayer = {};

    ['player_stats_batch.csv', 'player_stats_speed.csv'].forEach(function (filePath) {
        parseCsv(filePath).forEach(function (row) {
            const playerId = row.player_id;
            if (!statsByPlayer[playerId]) {
                statsByPlayer[playerId] = {
                    player_id: playerId,
                    player_name: row.player_name,
                };
                statColumns.forEach(function (column) {
                    statsByPlayer[playerId][column] = 0;
                });
            }

            statColumns.forEach(function (column) {
                statsByPlayer[playerId][column] += Number(row[column]) || 0;
            });
        });
    });

    return statsByPlayer;
}

const localStatsByPlayer = useLocalCsv ? loadLocalStats() : {};

// Dictionary for looking up player_id by player_name
const playerDictionary = {
    "Nikola Jokić": 203999,
    "Giannis Antetokounmpo": 203507,
    "LeBron James": 2544,
    "Joel Embiid": 203954,
    "Kevin Durant": 201142,
    "Stephen Curry": 201939,
    "Luka Dončić": 1629029,
    "Jayson Tatum": 1628369,
    "Jimmy Butler": 202710,
    "Kawhi Leonard": 202695,
    "Devin Booker": 1626164,
    "Damian Lillard": 203081,
    "Shai Gilgeous-Alexander": 1628983,
    "Anthony Davis": 203076,
    "Ja Morant": 1629630,
    "Donovan Mitchell": 1628378,
    "Zion Williamson": 1629627,
    "Kyrie Irving": 202681,
    "Trae Young": 1629027,
    "James Harden": 201935,
    "Paul George": 202331,
    "Jaylen Brown": 1627759,
    "Jamal Murray": 1627750,
    "Tyrese Haliburton": 1630169,
    "De'Aaron Fox": 1628368,
    "Anthony Edwards": 1630162,
    "Jalen Brunson": 1628973,
    "Domantas Sabonis": 1627734,
    "Jrue Holiday": 201950,
    "Bam Adebayo": 1628389,
    "Pascal Siakam": 1627783,
    "Kristaps Porziņģis": 204001,
    "Lauri Markkanen": 1628374,
    "Zach LaVine": 203897,
    "Jaren Jackson Jr.": 1628991,
    "Darius Garland": 1629636,
    "DeMar DeRozan": 201942,
    "Mikal Bridges": 1628969,
    "Bradley Beal": 203078,
    "LaMelo Ball": 1630163,
    "Karl-Anthony Towns": 1626157,
    "Klay Thompson": 202691,
    "Julius Randle": 203944,
    "Chris Paul": 101108,
    "Evan Mobley": 1630596,
    "Khris Middleton": 203114,
    "Tyrese Maxey": 1630178,
    "Aaron Gordon": 203932,
    "Brook Lopez": 201572,
    "Cade Cunningham": 1630595
};


// New Endpoint to display player stats by Player Name
app.get('/player.html', function (req, res) {
    const player_name = req.query['player_name'];
    if (!player_name) {
        res.send(`<h3>Player Name is required.</h3>`);
        return;
    }
    console.log(`Player Name: ${player_name}`);
    
    // Lookup player_id from the dictionary
    const player_id = playerDictionary[player_name];
    if (!player_id) {
        res.send(`<h3>Player name "${player_name}" not found in dictionary.</h3>`);
        return;
    }

    console.log(`Found Player ID: ${player_id} for Player Name: ${player_name}`);

    if (useLocalCsv) {
        const row = localStatsByPlayer[player_id];
        if (!row) {
            res.send(`<h3>No local CSV data found for player ID: ${player_id}</h3>`);
            return;
        }

        sendPlayerStats(res, player_id, function (column) {
            return row[column.replace('info:', '')] ?? 'N/A';
        });
        return;
    }

    hclient.table('pengyue_server_hbase').row(player_id.toString()).get(function (err, cells) {
        if (err) {
            console.error('Error fetching data from HBase:', err);
            res.send(`<h3>Error fetching data from HBase: ${err.message}</h3>`);
            return;
        }
        if (err || !cells || cells.length === 0) {
            res.send(`<h3>No data found for player ID: ${player_id}</h3>`);
            return;
        }

        const playerStats = rowToMap(cells);
        console.log(playerStats);

        // Prepare data for the template
        sendPlayerStats(res, player_id, function getStat(column) {
            return playerStats[column] ?? 'N/A';
        });
    });
});

function sendPlayerStats(res, player_id, getStat) {
    function calculateStat(numerator, denominator) {
        const num = Number(numerator) || 0;
        const den = Number(denominator) || 0;
        return den === 0 ? 'N/A' : (num / den).toFixed(2);
    }

    var template = filesystem.readFileSync('result.mustache').toString();
    var html = mustache.render(template, {
        player_id: player_id,
        player_name: getStat('info:player_name'),
        total_games: getStat('info:total_games'),
        total_minutes: getStat('info:total_minutes'),
        total_points: getStat('info:total_points'),
        total_rebounds: getStat('info:total_rebounds'),
        total_assists: getStat('info:total_assists'),
        total_steals: getStat('info:total_steals'),
        total_blocks: getStat('info:total_blocks'),
        total_field_goals: getStat('info:total_field_goals'),
        total_field_goals_attempted: getStat('info:total_field_goals_attempted'),
        total_3_point_goals: getStat('info:total_3_point_goals'),
        total_3_point_goals_attempted: getStat('info:total_3_point_goals_attempted'),
        total_free_throws: getStat('info:total_free_throws'),
        total_free_throws_attempted: getStat('info:total_free_throws_attempted'),
        total_plus_minus: getStat('info:total_plus_minus'),
    
        // Additional stats
        points_per_game: calculateStat(getStat('info:total_points'), getStat('info:total_games')),
        rebounds_per_game: calculateStat(getStat('info:total_rebounds'), getStat('info:total_games')),
        assists_per_game: calculateStat(getStat('info:total_assists'), getStat('info:total_games')),
        steals_per_game: calculateStat(getStat('info:total_steals'), getStat('info:total_games')),
        blocks_per_game: calculateStat(getStat('info:total_blocks'), getStat('info:total_games')),
        plus_minus_per_game: calculateStat(getStat('info:total_plus_minus'), getStat('info:total_games')),
        field_goal_percentage: calculateStat(
            getStat('info:total_field_goals'),
            getStat('info:total_field_goals_attempted')
        ),
        three_point_percentage: calculateStat(
            getStat('info:total_3_point_goals'),
            getStat('info:total_3_point_goals_attempted')
        ),
        free_throw_percentage: calculateStat(
            getStat('info:total_free_throws'),
            getStat('info:total_free_throws_attempted')
        ),
    });
    
    res.send(html);
}


app.listen(port, '127.0.0.1', () => {
    console.log(`Server is running on port ${port}`);
    console.log(useLocalCsv ? 'Using local CSV data.' : `Using HBase REST URL: ${hbaseUrl}`);
});
